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

package io.github.flink.gcp.connector.firestore.sink.writer;

import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.Timestamp;
import com.google.cloud.firestore.v1.FirestoreClient;
import com.google.firestore.admin.v1.Database;
import com.google.firestore.v1.BatchWriteRequest;
import com.google.firestore.v1.BatchWriteResponse;
import com.google.firestore.v1.Document;
import com.google.firestore.v1.Value;
import com.google.firestore.v1.Write;
import com.google.rpc.Code;
import com.google.rpc.Status;
import io.github.flink.gcp.connector.firestore.AbstractFirestoreRealGcpITCase;
import io.github.flink.gcp.connector.firestore.DatabaseDestination;
import io.github.flink.gcp.connector.firestore.sink.FirestoreWrite;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Measures what the real service answers each shape of refused write with, and whether it answers
 * for the write or for the whole request: the facts {@link FirestoreErrorClassifier} and the
 * writer's isolation pass rest on, which {@code FirestoreRejectionITCase} measured against the
 * emulator only.
 *
 * <p>Writes go through the production {@link FirestoreDatabaseAccess}, built without an emulator
 * endpoint and so over application-default credentials, with retries disabled, so each outcome is
 * the service's first answer. Where the service and the emulator disagree, the test asserts the
 * service and its comment names the emulator's answer.
 */
@EnabledIfEnvironmentVariable(named = "FIRESTORE_IT_PROJECT", matches = ".+")
@Tag("gated")
class FirestoreRejectionRealGcpITCase extends AbstractFirestoreRealGcpITCase {

    private static final Logger LOG =
            LoggerFactory.getLogger(FirestoreRejectionRealGcpITCase.class);

    private static final Timestamp STALE = Timestamp.ofTimeSecondsAndNanos(1, 0);

    private FirestoreDatabaseAccess access;
    private String collection;

    @BeforeEach
    void openAccess() throws Exception {
        access = RejectionProbes.open(database(), null);
        collection = uniqueCollection();
        write(() -> client().document(collection + "/existing").set(Map.of("v", 1L)));
    }

    @AfterEach
    void closeAccess() throws Exception {
        access.close();
    }

    @Test
    void aCreateOfAnExistingDocumentIsRefusedWithAlreadyExists() throws Exception {
        assertThat(solo(access, FirestoreWrite.create(path("existing"), Map.of("v", 2L))))
                .isEqualTo(StatusCode.Code.ALREADY_EXISTS);
    }

    @Test
    void anUpdateOfAMissingDocumentIsRefusedWithNotFound() throws Exception {
        assertThat(solo(access, FirestoreWrite.update(path("missing"), Map.of("v", 2L))))
                .isEqualTo(StatusCode.Code.NOT_FOUND);
    }

    @Test
    void aStalePreconditionOnAnExistingDocumentIsRefusedWithFailedPrecondition() throws Exception {
        assertThat(solo(access, FirestoreWrite.update(path("existing"), Map.of("v", 2L), STALE)))
                .isEqualTo(StatusCode.Code.FAILED_PRECONDITION);
        assertThat(solo(access, FirestoreWrite.delete(path("existing"), STALE)))
                .isEqualTo(StatusCode.Code.FAILED_PRECONDITION);
    }

    @Test
    void aStalePreconditionOnAMissingDocumentIsRefusedWithFailedPrecondition() throws Exception {
        // The emulator answers FAILED_PRECONDITION here too, rather than NOT_FOUND.
        assertThat(solo(access, FirestoreWrite.update(path("missing"), Map.of("v", 2L), STALE)))
                .isEqualTo(StatusCode.Code.FAILED_PRECONDITION);
        assertThat(solo(access, FirestoreWrite.delete(path("missing"), STALE)))
                .isEqualTo(StatusCode.Code.FAILED_PRECONDITION);
    }

    @Test
    void aCurrentPreconditionAppliesAndADeleteOfAMissingDocumentSucceeds() throws Exception {
        Timestamp current = read(path("existing")).getUpdateTime();

        assertThat(solo(access, FirestoreWrite.update(path("existing"), Map.of("w", 2L), current)))
                .isNull();
        assertThat(solo(access, FirestoreWrite.delete(path("missing")))).isNull();
    }

    @Test
    void everyInvalidDocumentIsRefusedWithInvalidArgument() throws Exception {
        for (FirestoreWrite invalid : invalidWrites()) {
            assertThat(solo(access, invalid))
                    .as("%s", invalid.getDocumentPath())
                    .isEqualTo(StatusCode.Code.INVALID_ARGUMENT);
        }
    }

    @Test
    void stateRefusalsAnswerOnlyTheirOwnWriteInABatch() throws Exception {
        Map<FirestoreWrite, StatusCode.Code> refusals =
                Map.of(
                        FirestoreWrite.create(path("existing"), Map.of("v", 2L)),
                        StatusCode.Code.ALREADY_EXISTS,
                        FirestoreWrite.update(path("missing"), Map.of("v", 2L)),
                        StatusCode.Code.NOT_FOUND,
                        FirestoreWrite.update(path("existing"), Map.of("v", 2L), STALE),
                        StatusCode.Code.FAILED_PRECONDITION);

        for (Map.Entry<FirestoreWrite, StatusCode.Code> refusal : refusals.entrySet()) {
            List<StatusCode.Code> outcomes =
                    batch(
                            access,
                            goodWrites(5, refusal.getKey().getOperation().name()),
                            refusal.getKey());

            assertThat(outcomes.subList(0, 5)).as("%s", refusal.getKey()).containsOnlyNulls();
            assertThat(outcomes.get(5)).as("%s", refusal.getKey()).isEqualTo(refusal.getValue());
        }
    }

    @Test
    void anInvalidArgumentAnswersEveryWriteOfTheRequest() throws Exception {
        // The reason the writer confirms an INVALID_ARGUMENT alone before routing it. The emulator
        // was measured for the reserved field name only.
        for (FirestoreWrite invalid : invalidWrites()) {
            assertThat(batch(access, goodWrites(5, "fanned"), invalid))
                    .as("%s", invalid.getDocumentPath())
                    .containsOnly(StatusCode.Code.INVALID_ARGUMENT);
        }
    }

    @Test
    void anArrayInsideAnArrayIsStoredOrRefusedForTheWholeRequest() throws Exception {
        // Google's documentation says that "in Standard edition databases, an array cannot contain
        // another array value as one of its elements", and the emulator refused one with
        // INVALID_ARGUMENT up to google-cloud-cli 591.0.0-emulators (594.0.1-emulators stores one).
        // The service's answer in the class's Standard-edition database has
        // changed twice: stored when measured on 2026-10-10, refused with "Nested arrays are not
        // allowed" on 2026-10-17, stored again on 2026-10-24. Asserting either answer alone turned
        // the weekly run red at each change, so the test accepts both and holds what the writer
        // relies on under each: a refusal names the nested array, answers every write of its
        // request like the shapes in invalidWrites() and applies none of them, and a stored value
        // reads back unchanged. An Enterprise-edition database stores one
        // (FirestoreTableRealGcpITCase). Each answer is logged only once its assertions hold, so
        // the weekly log records the service's answer and not a transient failure.
        List<Long> inner = List.of(1L);
        @Nullable
        Throwable alone =
                RejectionProbes.soloFailure(
                        access, FirestoreWrite.set(path("nested"), Map.of("v", List.of(inner))));
        if (alone == null) {
            assertThat(read(path("nested")).get("v")).isEqualTo(List.of(inner));
            LOG.info("A Standard-edition database stored an array in an array.");
        } else {
            // The message as well as the status, so that an INVALID_ARGUMENT for another reason,
            // such as a value the connector encoded wrongly, is not taken for this refusal.
            assertThat(FirestoreErrorClassifier.statusCode(alone))
                    .isEqualTo(StatusCode.Code.INVALID_ARGUMENT);
            assertThat(alone).hasStackTraceContaining("Nested arrays are not allowed");
            assertThat(read(path("nested")).exists()).isFalse();
            LOG.info("A Standard-edition database refused an array in an array.");
        }

        // The batch is judged on its own rather than against the solo answer, so a change of the
        // service's answer between the two requests cannot fail the test; what may not happen is
        // a request whose writes are answered differently.
        List<Throwable> fanned =
                RejectionProbes.batchFailures(
                        access,
                        goodWrites(5, "fanned"),
                        FirestoreWrite.set(path("nested-batch"), Map.of("v", List.of(inner))));
        List<String> good = List.of("fanned0", "fanned1", "fanned2", "fanned3", "fanned4");
        if (fanned.get(5) == null) {
            assertThat(fanned).containsOnlyNulls();
            // Every document is read back as well, because a failure without a status would not
            // fail an assertion on the statuses alone.
            assertThat(read(path("nested-batch")).get("v")).isEqualTo(List.of(inner));
            for (String id : good) {
                assertThat(read(path(id)).get("v")).as("%s", id).isEqualTo(1L);
            }
        } else {
            for (Throwable failure : fanned) {
                assertThat(failure).isNotNull();
                assertThat(FirestoreErrorClassifier.statusCode(failure))
                        .isEqualTo(StatusCode.Code.INVALID_ARGUMENT);
            }
            // The nested write's own message, as for the solo write, so that a request refused
            // for another reason is not taken for this refusal.
            assertThat(fanned.get(5)).hasStackTraceContaining("Nested arrays are not allowed");
            assertThat(read(path("nested-batch")).exists()).isFalse();
            for (String id : good) {
                assertThat(read(path(id)).exists()).as("%s", id).isFalse();
            }
        }
    }

    @Test
    void aRequestOverTenMebibytesIsApplied() throws Exception {
        // The service documents a 10 MiB request limit, and the writer budgets 9 MiB per request
        // on that premise. Twelve documents of 900 KiB, each within its own limit, are one request
        // of about 10.5 MiB, and the service applied it, as the emulator does. Sent as one raw
        // BatchWrite, so the request's size is what the assertion says rather than a premise about
        // how BulkWriter cuts its batches.
        //
        // A database created for the test starts with little write bandwidth, so the service may
        // answer some of the twelve writes RESOURCE_EXHAUSTED ("exceeded their maximum bandwidth
        // for writes, please retry with exponential backoff"; five of twelve in the scheduled E2E
        // run of 2026-11-07). That is a throttle of the database, not a refusal of the request's
        // size, so a write is taken as throttled only when its message names the write bandwidth;
        // any other status, a RESOURCE_EXHAUSTED for the message size included, fails the test.
        // A write answered UNAVAILABLE ("The service is temporarily unavailable. Please retry
        // with exponential backoff."; one of twelve on a third attempt in a manual run of
        // 2026-11-08) is taken as throttled too: no size refusal is answered that way. The
        // throttled writes are sent again with backoff, as the service asks, until every write is
        // applied; each is an upsert, so one applied despite its answer is applied again.
        String database = "projects/" + PROJECT + "/databases/" + database().getDatabaseId();
        String value = "y".repeat(900 * 1024);
        Value payload = Value.newBuilder().setStringValue(value).build();
        List<Write> pending = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            pending.add(
                    Write.newBuilder()
                            .setUpdate(
                                    Document.newBuilder()
                                            .setName(database + "/documents/" + path("large" + i))
                                            .putFields("v", payload))
                            .build());
        }
        try (FirestoreClient raw = FirestoreClient.create()) {
            // No attempt starts after four minutes, so a last request that runs to its own
            // timeout still ends well inside the class's ten-minute bound.
            long deadline = System.nanoTime() + Duration.ofMinutes(4).toNanos();
            long backoffMillis = 1_000;
            List<String> lastAnswers = new ArrayList<>();
            for (int attempt = 1; !pending.isEmpty(); attempt++) {
                if (attempt > 1) {
                    Thread.sleep(backoffMillis);
                    backoffMillis *= 2;
                    assertThat(System.nanoTime() - deadline)
                            .as(
                                    "still throttled after four minutes: %d writes, last answered"
                                            + " %s",
                                    pending.size(), lastAnswers)
                            .isNegative();
                }
                BatchWriteRequest request =
                        BatchWriteRequest.newBuilder()
                                .setDatabase(database)
                                .addAllWrites(pending)
                                .build();
                if (attempt == 1) {
                    assertThat(request.getSerializedSize()).isGreaterThan(10 * 1024 * 1024);
                }
                BatchWriteResponse response = raw.batchWrite(request);
                assertThat(response.getStatusList()).hasSize(pending.size());
                List<Write> throttled = new ArrayList<>();
                lastAnswers.clear();
                for (int i = 0; i < pending.size(); i++) {
                    Status status = response.getStatus(i);
                    if (status.getCode() == Code.UNAVAILABLE_VALUE
                            || (status.getCode() == Code.RESOURCE_EXHAUSTED_VALUE
                                    && status.getMessage()
                                            .contains("maximum bandwidth for writes"))) {
                        throttled.add(pending.get(i));
                        lastAnswers.add(
                                Code.forNumber(status.getCode()) + ": " + status.getMessage());
                    } else {
                        assertThat(status.getCode())
                                .as("attempt %d: %s", attempt, status)
                                .isEqualTo(Code.OK_VALUE);
                    }
                }
                LOG.info(
                        "Attempt {}: {} of {} writes throttled.",
                        attempt,
                        throttled.size(),
                        pending.size());
                pending = throttled;
            }
        }

        for (int i = 0; i < 12; i++) {
            assertThat(read(path("large" + i)).getString("v")).as("large%d", i).isEqualTo(value);
        }
    }

    @Test
    void everyWriteToADatabaseThatDoesNotExistIsRefusedWithNotFound() throws Exception {
        // Unmeasurable on the emulator, which serves any database id. A well-formed id that names
        // no database: the writer fails the job on NOT_FOUND rather than routing it, because the
        // status cannot tell a missing document from a missing database.
        try (FirestoreDatabaseAccess missing =
                RejectionProbes.open(
                        DatabaseDestination.of(PROJECT, "flink-absent-" + System.nanoTime()),
                        null)) {
            assertThat(batch(missing, goodWrites(3, "absent"), null))
                    .containsOnly(StatusCode.Code.NOT_FOUND);
        }
    }

    @Test
    void everyWriteToAMalformedDatabaseIdIsRefusedForTheRequest() throws Exception {
        // An id outside the service's grammar (upper case and an underscore). If the service
        // answered INVALID_ARGUMENT, the writer would confirm every write alone and route each,
        // which is ADR-0127's per-record case for checking the grammar in DatabaseDestination.
        try (FirestoreDatabaseAccess malformed =
                RejectionProbes.open(DatabaseDestination.of(PROJECT, "Bad_Id"), null)) {
            assertThat(batch(malformed, goodWrites(3, "malformed"), null))
                    .containsOnly(StatusCode.Code.NOT_FOUND);
        }
    }

    @Test
    void everyWriteToADatastoreModeDatabaseIsRefusedWithFailedPrecondition() throws Exception {
        DatabaseDestination datastoreMode =
                createDatabase(
                        Database.DatabaseType.DATASTORE_MODE, Database.DatabaseEdition.STANDARD);
        try (FirestoreDatabaseAccess wrongMode = RejectionProbes.open(datastoreMode, null)) {
            assertThat(batch(wrongMode, goodWrites(3, "mode"), null))
                    .containsOnly(StatusCode.Code.FAILED_PRECONDITION);
        }
    }

    private String path(String id) {
        return collection + "/" + id;
    }

    /**
     * One write of each shape the service refuses as invalid, each within the request limit. An
     * array inside an array is not one of them, because the service's answer to it changes ({@code
     * anArrayInsideAnArrayIsStoredOrRefusedForTheWholeRequest}).
     */
    private List<FirestoreWrite> invalidWrites() {
        Object deep = 1L;
        for (int depth = 0; depth < 25; depth++) {
            deep = Map.of("d", deep);
        }
        return List.of(
                FirestoreWrite.set(path("r"), Map.of("__x__", 1L)),
                FirestoreWrite.set(path("__x__"), Map.of("v", 1L)),
                FirestoreWrite.set(path("big"), Map.of("v", "x".repeat(1024 * 1024))),
                FirestoreWrite.set(path("deep"), Map.of("v", deep)));
    }

    private List<FirestoreWrite> goodWrites(int count, String prefix) {
        List<FirestoreWrite> writes = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            writes.add(FirestoreWrite.set(path(prefix + i), Map.of("v", 1L)));
        }
        return writes;
    }

    @Nullable
    private static StatusCode.Code solo(FirestoreDatabaseAccess access, FirestoreWrite write)
            throws Exception {
        return RejectionProbes.solo(access, write);
    }

    private static List<StatusCode.Code> batch(
            FirestoreDatabaseAccess access,
            List<FirestoreWrite> writes,
            @Nullable FirestoreWrite last)
            throws Exception {
        return RejectionProbes.batch(access, writes, last);
    }
}
