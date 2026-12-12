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

package io.github.flink.gcp.connector.bigtable.sink.tables;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.util.Preconditions;

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.rpc.AlreadyExistsException;
import com.google.api.gax.rpc.NotFoundException;
import com.google.bigtable.admin.v2.ColumnFamily;
import com.google.bigtable.admin.v2.CreateTableRequest;
import com.google.bigtable.admin.v2.GetTableRequest;
import com.google.bigtable.admin.v2.InstanceName;
import com.google.bigtable.admin.v2.ModifyColumnFamiliesRequest;
import com.google.bigtable.admin.v2.Table;
import com.google.bigtable.admin.v2.TableName;
import com.google.bigtable.admin.v2.Type;
import com.google.cloud.bigtable.admin.v2.BaseBigtableTableAdminSettings;
import com.google.cloud.bigtable.admin.v2.BigtableTableAdminClientV2;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.GrpcEventLoops;
import io.github.flink.gcp.connector.bigtable.BigtableClients;
import io.github.flink.gcp.connector.bigtable.TableDestination;
import io.github.flink.gcp.connector.bigtable.sink.ColumnFamilyType;
import io.github.flink.gcp.connector.bigtable.sink.GcRule;
import io.github.flink.gcp.connector.bigtable.sink.TableCreateOptions;
import io.github.flink.gcp.connector.bigtable.sink.TimestampGranularity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Default {@link TableAdmin} backed by the Bigtable {@link BigtableTableAdminClientV2}.
 *
 * <p>Each ensure or schema validation opens a short-lived client, closed with the call — together
 * with its channel — so its resources are not held for the writer's remaining lifetime for what is
 * typically a one-shot event ({@link #close()} therefore has nothing to release). With an emulator
 * endpoint the short-lived clients connect to it over a plaintext channel with no credentials.
 *
 * <p>Creation conflicts ({@code ALREADY_EXISTS}, the table or a family was created concurrently —
 * for example by a parallel subtask) are treated as success and resolved by re-reading: a lost
 * table-creation race falls through to the family reconciliation, and a lost family-addition race
 * re-reads and retries with the remaining absentees. The reconciliation reads the live families
 * first rather than blindly adding, because one {@code ModifyColumnFamilies} request is atomic — a
 * single already-existing family would fail the genuinely missing ones with it.
 *
 * <p>The reconciliation is self-bounding at the number of families the options declare, plus one: a
 * round that loses the race leaves strictly fewer of them missing. Spending that budget is a
 * contradiction rather than a slow ensure — a declared family disappearing between the read and the
 * modify, or a read not seeing what the modify reports — and it fails rather than looping on,
 * because a loop with no end stops the task thread and surfaces, if at all, as checkpoints that
 * stop completing and a task that will not cancel, never as the reconciliation that caused it,
 * whereas the failure becomes an {@link IOException} at the caller.
 *
 * <p>The client retries neither {@code CreateTable} nor {@code ModifyColumnFamilies} (their
 * retryable-code sets are empty), so a transiently failed ensure fails this call. Reactive repair
 * uses the writer's recovery budget; an ensure during SQL writer startup fails writer creation and
 * follows the job's restart policy.
 */
@Internal
public class BigtableTableAdmin implements TableAdmin {

    private static final Logger LOG = LoggerFactory.getLogger(BigtableTableAdmin.class);

    private final ClientEndpoint endpoint;
    @Nullable private final CredentialsProvider credentialsOverride;

    /** Creates an admin at the default endpoint, using application-default credentials. */
    public BigtableTableAdmin() {
        this(ClientEndpoint.serviceDefault(), null);
    }

    /**
     * Creates an admin using application-default credentials, or none on an emulator.
     *
     * @param endpoint the Admin API endpoint
     */
    public BigtableTableAdmin(ClientEndpoint endpoint) {
        this(endpoint, null);
    }

    /**
     * Creates the admin.
     *
     * @param endpoint the Admin API endpoint
     * @param credentialsOverride the runtime-loaded service-account provider, or {@code null} to
     *     preserve application-default credentials
     */
    public BigtableTableAdmin(
            ClientEndpoint endpoint, @Nullable CredentialsProvider credentialsOverride) {
        this.endpoint = Preconditions.checkNotNull(endpoint, "endpoint must not be null");
        Preconditions.checkArgument(
                !endpoint.isEmulator() || credentialsOverride == null,
                "credentialsOverride cannot be combined with an emulator endpoint");
        this.credentialsOverride = credentialsOverride;
    }

    @Override
    public EnsureResult ensureTable(TableDestination destination, TableCreateOptions options)
            throws IOException {
        try (GrpcEventLoops.LeasedClient<BigtableTableAdminClientV2> leased = newClient()) {
            BigtableTableAdminClientV2 client = leased.client();
            return ensureWith(
                    destination,
                    options,
                    client::createTable,
                    tableId -> familyTypesOf(client, destination),
                    client::modifyColumnFamilies);
        } catch (ColumnFamilyTypes.Mismatch e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IOException(
                    "Failed to create Bigtable table "
                            + destination
                            + " or its missing column families.",
                    e);
        }
    }

    /**
     * Ensures the table through the three admin operations, taken as functional values rather than
     * as the client that performs them.
     *
     * <p>The seam lets tests drive reconciliation races directly (#414), using the same functional
     * shape as {@code BigtableBatcherAdapter} (ADR-0047). This repository uses no mocking
     * framework, and the client here is built inside {@link #ensureTable} and closed with it, so
     * nothing can hand in a scripted one. Nor can the emulator substitute: what needs driving is a
     * <em>concurrent</em> family addition landing between one call's read and its modify, and
     * nothing short of interposing on the RPC stream can time it. Measured on the pre-seam code
     * (2026-08-09): a mutant that returned instead of looping, and one that looped without
     * re-reading, each survived this module's whole non-gated suite — every test that reaches this
     * class; the gated real-GCP auto-creation cases are single-threaded and would not produce the
     * race either.
     *
     * <p>What the seam leaves outside is one projection, of the live table onto its family types,
     * which {@code BigtableTableAdminEmulatorITCase} pins in both directions — its no-op case fails
     * if the read reports too few families, its amend case if it reports too many. That ITCase is
     * also why the method references binding this call to a real client are covered, unlike the
     * untested wiring #321 found: it drives {@link #ensureTable} itself down the creation, the
     * addition and the no-op path.
     */
    @VisibleForTesting
    static EnsureResult ensureWith(
            TableDestination destination,
            TableCreateOptions options,
            Consumer<CreateTableRequest> createTable,
            Function<String, Map<String, Type>> readFamilyTypes,
            Consumer<ModifyColumnFamiliesRequest> modifyFamilies) {
        try {
            createTable.accept(toCreateTableRequest(destination, options));
            LOG.info(
                    "Created Bigtable table {} with column families {}",
                    destination,
                    options.getColumnFamilies().keySet());
            return EnsureResult.created(options.getColumnFamilies().keySet());
        } catch (AlreadyExistsException e) {
            LOG.info("Bigtable table {} already exists, not creating it", destination);
        }
        return addMissingFamilies(destination, options, readFamilyTypes, modifyFamilies);
    }

    /**
     * Adds the declared families an existing table lacks, in one atomic request per round. A round
     * that loses the race to a parallel subtask ({@code ALREADY_EXISTS}: the atomic request added
     * nothing) re-reads and retries with what is still missing.
     *
     * <p>The round budget is the declared family count plus one, which is the exact bound rather
     * than a chosen cap: a losing round means at least one family this call found missing is now
     * present, so the missing set shrinks strictly and is a subset of the declared families. At
     * most that many rounds can lose, and one more either adds the remainder or finds nothing to
     * add. Spending it is therefore not a slow ensure but a contradiction — see the tripwire's own
     * message — and it fails rather than spinning, because a loop with no end holds the task thread
     * and would be reported only as checkpoints that stop completing, while the failure is a retry
     * the writer's recovery schedule already knows how to spend.
     */
    private static EnsureResult addMissingFamilies(
            TableDestination destination,
            TableCreateOptions options,
            Function<String, Map<String, Type>> readFamilyTypes,
            Consumer<ModifyColumnFamiliesRequest> modifyFamilies) {
        int rounds = options.getColumnFamilies().size() + 1;
        Map<String, ColumnFamilyType> expectedTypes = options.getColumnFamilyTypes();
        boolean validateTypes =
                expectedTypes.values().stream().anyMatch(type -> type != ColumnFamilyType.RAW);
        // Carried out of the loop for the tripwire's message: which families were still absent is
        // the one thing an operator meeting it can act on, and the last round is the only round
        // that knows.
        Set<String> stillMissing = options.getColumnFamilies().keySet();
        for (int budget = rounds; budget > 0; budget--) {
            Map<String, Type> live = readFamilyTypes.apply(destination.getTable());
            // Raw-only options predate typed provisioning and constrain creation, not existing
            // family types. Aggregate declarations opt into checking the whole declared schema.
            if (validateTypes) {
                ColumnFamilyTypes.check(destination, expectedTypes, live, true);
            }
            Set<String> existing = live.keySet();
            Map<String, GcRule> missing = new LinkedHashMap<>(options.getColumnFamilies());
            missing.keySet().removeAll(existing);
            if (missing.isEmpty()) {
                return EnsureResult.familiesAdded(0, existing);
            }
            stillMissing = missing.keySet();
            try {
                modifyFamilies.accept(
                        toModifyColumnFamiliesRequest(destination, missing, expectedTypes));
                LOG.info(
                        "Added column families {} to Bigtable table {}",
                        missing.keySet(),
                        destination);
                Set<String> afterEnsure = new LinkedHashSet<>(existing);
                afterEnsure.addAll(missing.keySet());
                return EnsureResult.familiesAdded(missing.size(), afterEnsure);
            } catch (AlreadyExistsException e) {
                LOG.info(
                        "A column family of Bigtable table {} was added concurrently; re-reading"
                                + " and retrying the remainder",
                        destination);
            }
        }
        throw new IllegalStateException(
                "The column families "
                        + stillMissing
                        + " declared for Bigtable table "
                        + destination
                        + " were still missing after "
                        + rounds
                        + " reconciliation rounds, each of which was told the families it was"
                        + " adding already exist. A round only repeats when a family it read as"
                        + " missing was added concurrently, so a declared family is being deleted"
                        + " between the read and the modify, or the read is not seeing what the"
                        + " modify reports.");
    }

    @Override
    public void validateFamilies(
            TableDestination destination,
            Map<String, ColumnFamilyType> expected,
            boolean allowMissing)
            throws IOException {
        try (GrpcEventLoops.LeasedClient<BigtableTableAdminClientV2> leased = newClient()) {
            BigtableTableAdminClientV2 client = leased.client();
            ColumnFamilyTypes.check(
                    destination, expected, familyTypesOf(client, destination), allowMissing);
        } catch (NotFoundException e) {
            if (!allowMissing) {
                throw new IOException("Bigtable table " + destination + " does not exist.", e);
            }
        } catch (ColumnFamilyTypes.Mismatch e) {
            throw e;
        } catch (RuntimeException e) {
            throw new IOException(
                    "Failed to inspect Bigtable column family types for " + destination, e);
        }
    }

    /** Reads protobuf types without parsing unrelated families through the SDK type vocabulary. */
    private static Map<String, Type> familyTypesOf(
            BigtableTableAdminClientV2 client, TableDestination destination) {
        Table table =
                client.getTable(
                        GetTableRequest.newBuilder()
                                .setName(tableName(destination))
                                .setView(Table.View.SCHEMA_VIEW)
                                .build());
        Map<String, Type> types = new LinkedHashMap<>();
        table.getColumnFamiliesMap()
                .forEach((name, family) -> types.put(name, family.getValueType()));
        return types;
    }

    /**
     * Translates the create options into the table-creation request.
     *
     * <p>A raw family declared without a rule goes on the wire as an empty family; every other
     * family carries its rule, an empty one standing for none, and its value type unless it is raw.
     * The granularity is set only when the options name one, so a request without it is the one
     * this connector sent before the option existed.
     */
    @VisibleForTesting
    static CreateTableRequest toCreateTableRequest(
            TableDestination destination, TableCreateOptions options) {
        Table.Builder table = Table.newBuilder();
        Map<String, ColumnFamilyType> types = options.getColumnFamilyTypes();
        options.getColumnFamilies()
                .forEach(
                        (name, rule) -> {
                            ColumnFamilyType type = types.getOrDefault(name, ColumnFamilyType.RAW);
                            table.putColumnFamilies(
                                    name,
                                    rule == null && type == ColumnFamilyType.RAW
                                            ? ColumnFamily.getDefaultInstance()
                                            : toColumnFamily(rule, type));
                        });
        TimestampGranularity granularity = options.getTimestampGranularity();
        if (granularity != null) {
            table.setGranularity(toGranularity(granularity));
        }
        return CreateTableRequest.newBuilder()
                .setParent(
                        InstanceName.of(destination.getProject(), destination.getInstance())
                                .toString())
                .setTableId(destination.getTable())
                .setTable(table)
                .build();
    }

    private static Table.TimestampGranularity toGranularity(TimestampGranularity granularity) {
        switch (granularity) {
            case MILLIS:
                return Table.TimestampGranularity.MILLIS;
            case MICROS:
                return Table.TimestampGranularity.MICROS;
            default:
                throw new IllegalStateException("Unknown timestamp granularity " + granularity);
        }
    }

    /**
     * Translates the given families into one atomic family-addition request. Unlike creation, a raw
     * family declared without a rule carries an empty one.
     */
    @VisibleForTesting
    static ModifyColumnFamiliesRequest toModifyColumnFamiliesRequest(
            TableDestination destination,
            Map<String, GcRule> families,
            Map<String, ColumnFamilyType> types) {
        ModifyColumnFamiliesRequest.Builder request =
                ModifyColumnFamiliesRequest.newBuilder().setName(tableName(destination));
        families.forEach(
                (name, rule) ->
                        request.addModificationsBuilder()
                                .setId(name)
                                .setCreate(
                                        toColumnFamily(
                                                rule,
                                                types.getOrDefault(name, ColumnFamilyType.RAW))));
        return request.build();
    }

    /** One family with its rule, an empty one standing for none, and its non-raw value type. */
    private static ColumnFamily toColumnFamily(@Nullable GcRule rule, ColumnFamilyType type) {
        ColumnFamily.Builder family =
                ColumnFamily.newBuilder()
                        .setGcRule(
                                rule == null
                                        ? com.google.bigtable.admin.v2.GcRule.getDefaultInstance()
                                        : toGcRule(rule));
        if (type != ColumnFamilyType.RAW) {
            family.setValueType(ColumnFamilyTypes.toProto(type));
        }
        return family.build();
    }

    /**
     * Translates the sink's serializable rule into the admin protobuf. The age goes
     * seconds-and-nanos to seconds-and-nanos, so no magnitude a {@link Duration} can hold overflows
     * it. A composite holds at least two rules ({@link GcRule#union(GcRule...)}), so none collapses
     * into its only member.
     */
    @VisibleForTesting
    static com.google.bigtable.admin.v2.GcRule toGcRule(GcRule rule) {
        com.google.bigtable.admin.v2.GcRule.Builder proto =
                com.google.bigtable.admin.v2.GcRule.newBuilder();
        switch (rule.getKind()) {
            case MAX_VERSIONS:
                return proto.setMaxNumVersions(rule.getMaxVersions()).build();
            case MAX_AGE:
                Duration maxAge = rule.getMaxAge();
                return proto.setMaxAge(
                                com.google.protobuf.Duration.newBuilder()
                                        .setSeconds(maxAge.getSeconds())
                                        .setNanos(maxAge.getNano()))
                        .build();
            case UNION:
                com.google.bigtable.admin.v2.GcRule.Union.Builder union = proto.getUnionBuilder();
                for (GcRule nested : rule.getRules()) {
                    union.addRules(toGcRule(nested));
                }
                return proto.build();
            case INTERSECTION:
                com.google.bigtable.admin.v2.GcRule.Intersection.Builder intersection =
                        proto.getIntersectionBuilder();
                for (GcRule nested : rule.getRules()) {
                    intersection.addRules(toGcRule(nested));
                }
                return proto.build();
        }
        throw new IllegalStateException("Unknown GcRule kind: " + rule.getKind());
    }

    private static String tableName(TableDestination destination) {
        return TableName.of(
                        destination.getProject(), destination.getInstance(), destination.getTable())
                .toString();
    }

    @Override
    public void close() {
        // Clients are short-lived within ensureTable; there is nothing to release here.
    }

    /** Opens a short-lived client, on the connector's gRPC event-loop group (ADR-0208). */
    private GrpcEventLoops.LeasedClient<BigtableTableAdminClientV2> newClient() throws IOException {
        try {
            return BigtableClients.openTableAdmin(
                    BigtableClients.tableAdminSettings(endpoint, credentialsOverride), endpoint);
        } catch (IOException | RuntimeException e) {
            throw new IOException("Failed to create the Bigtable admin client", e);
        }
    }

    /** Builds the admin settings, exposed so tests can verify credential injection. */
    @VisibleForTesting
    public BaseBigtableTableAdminSettings settings() throws IOException {
        return BigtableClients.tableAdminSettings(endpoint, credentialsOverride).build();
    }
}
