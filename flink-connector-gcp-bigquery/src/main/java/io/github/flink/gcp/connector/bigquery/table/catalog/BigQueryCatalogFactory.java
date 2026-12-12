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

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.Catalog;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.factories.FactoryUtil;

import io.github.flink.gcp.connector.base.options.ResourceNames;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.EmulatorEndpoint;
import io.github.flink.gcp.connector.base.rpc.ServiceEndpoint;
import io.github.flink.gcp.connector.base.table.OptionSetters;
import io.github.flink.gcp.connector.bigquery.sink.tables.BigQueryTableAdmin;
import io.github.flink.gcp.connector.bigquery.table.BigQueryCatalogOptions;
import io.github.flink.gcp.connector.bigquery.table.BigQueryDynamicTableFactory;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/**
 * Creates the {@code bigquery} catalog from a {@code CREATE CATALOG} statement's options.
 *
 * <p>The identifier is the table connector's, as the JDBC connector uses {@code jdbc} for both;
 * factory discovery tells the two apart by factory type. Every check here reads the options alone:
 * the factory and {@link BigQueryCatalog#open} make no request, so a statement that only creates or
 * selects the catalog needs neither credentials nor the network (docs/adr/0168).
 */
@Internal
public class BigQueryCatalogFactory implements CatalogFactory {

    @Override
    public String factoryIdentifier() {
        return BigQueryDynamicTableFactory.IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return new HashSet<>(
                Arrays.asList(
                        BigQueryCatalogOptions.PROJECT, BigQueryCatalogOptions.DEFAULT_DATABASE));
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return new HashSet<>(
                Arrays.asList(
                        BigQueryCatalogOptions.SERVICE_ACCOUNT_KEY_FILE,
                        BigQueryCatalogOptions.ENDPOINT,
                        BigQueryCatalogOptions.REST_ENDPOINT,
                        BigQueryCatalogOptions.EMULATOR_ENDPOINT,
                        BigQueryCatalogOptions.EMULATOR_REST_ENDPOINT,
                        BigQueryCatalogOptions.SCAN_PARENT_PROJECT,
                        BigQueryCatalogOptions.SINK_PARENT_PROJECT));
    }

    @Override
    public Catalog createCatalog(Context context) {
        FactoryUtil.CatalogFactoryHelper helper =
                FactoryUtil.createCatalogFactoryHelper(this, context);
        helper.validate();
        ReadableConfig config = helper.getOptions();

        String project = config.get(BigQueryCatalogOptions.PROJECT);
        String defaultDatabase = config.get(BigQueryCatalogOptions.DEFAULT_DATABASE);
        String keyFile =
                config.getOptional(BigQueryCatalogOptions.SERVICE_ACCOUNT_KEY_FILE).orElse(null);
        String endpoint = config.getOptional(BigQueryCatalogOptions.ENDPOINT).orElse(null);
        String restEndpoint = config.getOptional(BigQueryCatalogOptions.REST_ENDPOINT).orElse(null);
        String emulatorEndpoint =
                config.getOptional(BigQueryCatalogOptions.EMULATOR_ENDPOINT).orElse(null);
        String emulatorRestEndpoint =
                config.getOptional(BigQueryCatalogOptions.EMULATOR_REST_ENDPOINT).orElse(null);
        String scanParentProject =
                config.getOptional(BigQueryCatalogOptions.SCAN_PARENT_PROJECT).orElse(null);
        String sinkParentProject =
                config.getOptional(BigQueryCatalogOptions.SINK_PARENT_PROJECT).orElse(null);

        BigQueryDynamicTableFactory.checkCredentials(config);
        BigQueryDynamicTableFactory.checkEndpointsAreExclusive(config);
        if ((endpoint == null) != (restEndpoint == null)) {
            // The emulator pair's rule, for the same reason: the catalog's metadata requests go to
            // the REST endpoint and its tables' rows through the Storage API, and a table it
            // resolves would otherwise carry half a configuration (ADR-0213).
            throw new ValidationException(
                    "Options '"
                            + BigQueryCatalogOptions.ENDPOINT.key()
                            + "' and '"
                            + BigQueryCatalogOptions.REST_ENDPOINT.key()
                            + "' go together in a catalog: its metadata requests use the REST"
                            + " endpoint and its tables' rows the Storage API one.");
        }
        if ((emulatorEndpoint == null) != (emulatorRestEndpoint == null)) {
            // Either half alone splits the catalog across two services: its metadata requests use
            // the REST endpoint, and the tables it resolves read and write over gRPC. With one
            // endpoint missing, one of the two would reach BigQuery itself on ADC — the tables'
            // rows included, under a schema the emulator answered.
            throw new ValidationException(
                    "Options '"
                            + BigQueryCatalogOptions.EMULATOR_ENDPOINT.key()
                            + "' and '"
                            + BigQueryCatalogOptions.EMULATOR_REST_ENDPOINT.key()
                            + "' go together in a catalog: its metadata requests use the REST"
                            + " endpoint and its tables' rows the gRPC one.");
        }
        // Path components the catalog and its tables compose into resource names (ADR-0127).
        // Both parent projects take the noun the table layer checks them under, so a rejection
        // reads the same here as when a table is planned. An absent one is not checked.
        checkComponent(BigQueryCatalogOptions.PROJECT, project, "project");
        checkComponent(BigQueryCatalogOptions.DEFAULT_DATABASE, defaultDatabase, "dataset");
        checkComponent(
                BigQueryCatalogOptions.SCAN_PARENT_PROJECT, scanParentProject, "parentProject");
        checkComponent(
                BigQueryCatalogOptions.SINK_PARENT_PROJECT, sinkParentProject, "parentProject");
        // Parsed last, after every check that refuses an option outright, as the table factory
        // does: a statement told to remove an option is not helped by an answer about its shape.
        BigQueryDynamicTableFactory.validateEndpoints(config);
        ClientEndpoint metadataEndpoint = metadataEndpoint(restEndpoint, emulatorRestEndpoint);

        return new BigQueryCatalog(
                context.getName(),
                project,
                defaultDatabase,
                BigQueryCatalog.carriedOptions(
                        keyFile,
                        endpoint,
                        restEndpoint,
                        emulatorEndpoint,
                        emulatorRestEndpoint,
                        scanParentProject,
                        sinkParentProject),
                () -> BigQueryTableAdmin.restClient(keyFile, metadataEndpoint, project));
    }

    /**
     * Returns where the catalog's own REST client sends its metadata requests: the production REST
     * endpoint, the emulator's REST endpoint, or the default; the caller has refused both.
     */
    @VisibleForTesting
    static ClientEndpoint metadataEndpoint(
            @Nullable String restEndpoint, @Nullable String emulatorRestEndpoint) {
        return ClientEndpoint.of(
                restEndpoint == null
                        ? null
                        : ServiceEndpoint.parse(
                                restEndpoint, BigQueryCatalogOptions.REST_ENDPOINT.key()),
                emulatorRestEndpoint == null
                        ? null
                        : EmulatorEndpoint.parse(
                                emulatorRestEndpoint,
                                BigQueryCatalogOptions.EMULATOR_REST_ENDPOINT.key()));
    }

    private static void checkComponent(
            ConfigOption<String> option, @Nullable String value, String noun) {
        OptionSetters.accept(
                option.key(), value, component -> ResourceNames.checkComponent(component, noun));
    }
}
