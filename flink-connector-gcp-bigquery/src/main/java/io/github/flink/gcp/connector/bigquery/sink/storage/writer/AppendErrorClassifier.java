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

package io.github.flink.gcp.connector.bigquery.sink.storage.writer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.ExceptionUtils;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.bigquery.storage.v1.Exceptions;
import com.google.cloud.bigquery.storage.v1.StorageError;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.StatusCodes;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;

import javax.annotation.Nullable;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;

/**
 * Classifies Storage Write API append failures into the error classes the writer routes on.
 *
 * <ul>
 *   <li>{@link Kind#ROW_LEVEL} — the append was rejected because of specific rows, identified by
 *       index ({@link Exceptions.AppendSerializtionError}); the remaining rows of the batch are
 *       valid. Routed to the configured {@code FailureHandler}.
 *   <li>{@link Kind#TRANSIENT} — the failure is retriable ({@code UNAVAILABLE}, {@code ABORTED},
 *       {@code INTERNAL}, {@code CANCELLED}, {@code DEADLINE_EXCEEDED}, {@code RESOURCE_EXHAUSTED}
 *       and {@code UNKNOWN}). These are normally retried inside the SDK; when one still surfaces,
 *       the writer re-appends the batch itself within a bounded retry budget. {@code UNKNOWN} is
 *       treated as transient deliberately: retrying is safe under at-least-once semantics and the
 *       budget bounds the delay if the error turns out to be permanent.
 *   <li>{@link Kind#TERMINAL} — everything else ({@code INVALID_ARGUMENT}, {@code
 *       PERMISSION_DENIED}, {@code NOT_FOUND}, failures without any status code, ...): retrying
 *       cannot help, the failure must surface and fail the checkpoint. {@code NOT_FOUND} and {@code
 *       PERMISSION_DENIED} are classified terminal here; callers intercept them beforehand through
 *       {@link #isMissingTable} or {@link #isExistenceMasked} when table auto-creation applies.
 * </ul>
 *
 * <p>Orthogonal to the classes above, {@link #isSchemaMismatch}, {@link #requiresWriterRefresh},
 * {@link #isMissingTable} and {@link #isExistenceMasked} detect failures a caller intercepts before
 * classification: schema mismatches (repaired by a schema update when enabled), stale-stream-writer
 * failures (repaired by rebuilding the destination's writer) and a destination table that is not
 * there — which the writers repair by creating it and the committer, holding the narrower verdict,
 * waits out.
 */
@Internal
public final class AppendErrorClassifier {

    /** The error classes appends can fail with. */
    enum Kind {
        TRANSIENT,
        TERMINAL,
        ROW_LEVEL
    }

    private static final Set<Status.Code> TRANSIENT_CODES =
            Collections.unmodifiableSet(
                    EnumSet.of(
                            Status.Code.UNAVAILABLE,
                            Status.Code.ABORTED,
                            Status.Code.INTERNAL,
                            Status.Code.CANCELLED,
                            Status.Code.DEADLINE_EXCEEDED,
                            Status.Code.RESOURCE_EXHAUSTED,
                            Status.Code.UNKNOWN));

    /** Storage error codes cured by rebuilding the destination's stream writer. */
    private static final Set<StorageError.StorageErrorCode> REFRESH_CODES =
            Collections.unmodifiableSet(
                    EnumSet.of(
                            StorageError.StorageErrorCode.STREAM_FINALIZED,
                            StorageError.StorageErrorCode.STREAM_NOT_FOUND,
                            StorageError.StorageErrorCode.INVALID_STREAM_STATE));

    private AppendErrorClassifier() {}

    /**
     * Classifies the given failure by walking its cause chain.
     *
     * @param t the failure
     * @return the error class
     */
    static Kind classify(Throwable t) {
        if (findRowLevel(t).isPresent()) {
            return Kind.ROW_LEVEL;
        }
        Status.Code code =
                ExceptionUtils.findThrowable(t, cause -> codeOf(cause) != null)
                        .map(AppendErrorClassifier::codeOf)
                        .orElse(null);
        return code != null && TRANSIENT_CODES.contains(code) ? Kind.TRANSIENT : Kind.TERMINAL;
    }

    /**
     * Returns whether the failure is transient (and not row-level): safe to retry in place.
     *
     * @param t the failure
     * @return whether the failure is transient
     */
    public static boolean isTransient(Throwable t) {
        return classify(t) == Kind.TRANSIENT;
    }

    /**
     * Finds a row-level append error (row indices to error messages) in the cause chain.
     *
     * <p>Matches the SDK's legacy-named {@link Exceptions.AppendSerializtionError} base class so
     * the correctly spelled {@code AppendSerializationError} subclass is covered too. An error
     * without row indices is not row-level — it falls through to status-code classification.
     *
     * <p>An error whose <em>own</em> status code is transient is also not row-level: the SDK copies
     * the response's status code verbatim onto the row-detailed exception, so row details under a
     * transient code would be an availability verdict, not a per-row data verdict. Retrying the
     * whole batch is always safe (a failed append wrote nothing), while routing rows to the failure
     * handler on a transient verdict could dead-letter or drop rows that a later attempt would
     * write. This keeps "outage-shaped failures never reach the handler" a property of this code
     * rather than of the service's conventions.
     *
     * @param t the failure
     * @return the row-level error, or empty
     */
    static Optional<Exceptions.AppendSerializtionError> findRowLevel(Throwable t) {
        return ExceptionUtils.findThrowable(t, Exceptions.AppendSerializtionError.class)
                .filter(e -> !e.getRowIndexToErrorMessage().isEmpty())
                .filter(e -> !TRANSIENT_CODES.contains(e.getStatus().getCode()));
    }

    /**
     * Returns whether the failure may mean the destination table is not there — the signal both
     * storage writers repair by creating it under {@link
     * io.github.flink.gcp.connector.bigquery.sink.CreateDisposition#CREATE_IF_NEEDED}, and the
     * committer waits out while a just-created table propagates.
     *
     * <p>Two status codes, and the second is a measurement rather than a precaution. Reaching a
     * table that does not exist does <b>not</b> answer {@code NOT_FOUND} on the real service: it
     * answers {@code PERMISSION_DENIED}, "Permission '&lt;permission&gt;' denied on resource
     * '&lt;table&gt;' (or it may not exist)" — existence masked, as an API that must not let an
     * unauthorised caller probe for table names has to. Three observations, and no rule connects
     * them: a default-stream append against an absent table said {@code TABLES_GET}, the
     * propagation window after that writer created the table said {@code TABLES_UPDATE_DATA} (both
     * 2026-08-06), and {@code CreateWriteStream} against an absent table said {@code
     * TABLES_UPDATE_DATA} (2026-08-08) — so the permission tracks neither the RPC nor whether the
     * table is absent, and is not something to match on. All were measured with credentials the
     * REST API answers "Not found" for on the same table, so the permission was present and only
     * the table was missing. The goccy emulator answers {@code NOT_FOUND} (and {@code UNKNOWN} on
     * both the default stream and {@code CreateWriteStream}), which is why every emulator test
     * passed while auto-creation had never once fired against the service.
     *
     * <p>Status codes rather than the message text: the "(or it may not exist)" wording is the
     * service's prose and nothing pins it, and the permission it names has now been seen to differ
     * for the same question. What the wider rule costs is one table-creation attempt when the
     * caller really does lack the permission — and that attempt fails naming {@code
     * bigquery.tables.create}, which tells a reader more than the masked permission did. The
     * writers apply this only under {@code CREATE_IF_NEEDED} and only once per repair, so the cost
     * there is bounded at one wasted REST call.
     *
     * <p>A failure that names rows is excluded: the SDK copies the response's status code onto a
     * row-detailed exception, so rows plus a code is a verdict about the data, not about the
     * table's existence. That guard is doing real work for {@code PERMISSION_DENIED} and none for
     * {@code NOT_FOUND}, which nothing has been seen to attach row details to — it is written about
     * the shape rather than about the code so the two cannot drift.
     *
     * @param t the failure
     * @return whether the destination table may not exist
     */
    static boolean isMissingTable(Throwable t) {
        return isExistenceMasked(t)
                || (findRowLevel(t).isEmpty() && hasCode(t, Status.Code.NOT_FOUND));
    }

    /**
     * Returns whether the failure is the <em>masked</em> half of {@code isMissingTable} alone: the
     * {@code PERMISSION_DENIED} the service answers rather than admit a resource is not there.
     *
     * <p>It exists for the committer, which must not take the whole verdict, and the reason is the
     * discipline this classifier's own history teaches rather than a second measurement: <b>widen
     * only what was observed</b>. Every recorded observation of a table the service will not
     * confirm is the masked code; {@code NOT_FOUND} is in the wide verdict for the emulator, which
     * answers it, and for the writers, which recovered on it before any of this was measured.
     * Extending a commit-time allowance to a code the real service has never been seen to answer
     * for this condition would be the same unbacked inference that made the wide verdict necessary
     * — this time in the direction that spends a recovery budget per committable rather than one
     * that saves a job.
     *
     * <p>What sits in that direction, unmeasured, is the reason not to guess: {@code FlushRows}
     * targets a write stream, streams age out on a seven-day TTL, and a missing stream is terminal
     * mid-run — but what expiry answers is undocumented and unmeasured here, and a gone stream is
     * recognised elsewhere in this class by a {@code StorageError} rather than by a status code.
     * That is an argument for not widening, not a claim about what expiry returns.
     *
     * @param t the failure
     * @return whether the failure is the masked-existence code
     */
    public static boolean isExistenceMasked(Throwable t) {
        return findRowLevel(t).isEmpty() && hasCode(t, Status.Code.PERMISSION_DENIED);
    }

    /**
     * Returns whether the failure is a schema mismatch: the appended rows carry fields the
     * destination table's schema (as cached by the Storage Write API backend) does not have.
     *
     * <p>Detected as the SDK's typed {@link Exceptions.SchemaMismatchedException} or as a {@link
     * StorageError} of code {@code SCHEMA_MISMATCH_EXTRA_FIELDS} attached to a gRPC status in the
     * cause chain.
     *
     * @param t the failure
     * @return whether the failure is a schema mismatch
     */
    static boolean isSchemaMismatch(Throwable t) {
        return ExceptionUtils.findThrowable(t, Exceptions.SchemaMismatchedException.class)
                        .isPresent()
                || hasStorageErrorCode(
                        t, EnumSet.of(StorageError.StorageErrorCode.SCHEMA_MISMATCH_EXTRA_FIELDS));
    }

    /**
     * Returns whether the failure reports the stream writer itself as stale — finalized, unknown to
     * the backend, in an invalid state, or dead client-side ({@link #isWriterClosed}) — and is
     * cured by rebuilding the destination's writer and re-appending, rather than being terminal.
     *
     * @param t the failure
     * @return whether rebuilding the stream writer repairs the failure
     */
    static boolean requiresWriterRefresh(Throwable t) {
        return isWriterClosed(t)
                || ExceptionUtils.findThrowable(
                                t,
                                cause ->
                                        cause instanceof Exceptions.StreamFinalizedException
                                                || cause instanceof Exceptions.StreamNotFound)
                        .isPresent()
                || hasStorageErrorCode(t, REFRESH_CODES);
    }

    /**
     * Converts a response-embedded error into the SDK's typed storage exception when it carries a
     * packed {@link StorageError} the SDK recognizes.
     *
     * @param error the error of a completed append response
     * @return the typed exception, or {@code null}
     */
    static Exceptions.StorageException toStorageException(com.google.rpc.Status error) {
        return Exceptions.toStorageException(error, null);
    }

    /** Whether the cause chain carries a packed {@link StorageError} with one of the codes. */
    private static boolean hasStorageErrorCode(
            Throwable t, Set<StorageError.StorageErrorCode> codes) {
        // StatusProto walks the cause chain to the nearest gRPC status trailers itself.
        com.google.rpc.Status status = StatusProto.fromThrowable(t);
        if (status == null) {
            return false;
        }
        for (Any detail : status.getDetailsList()) {
            if (detail.is(StorageError.class)) {
                try {
                    return codes.contains(detail.unpack(StorageError.class).getCode());
                } catch (InvalidProtocolBufferException e) {
                    return false;
                }
            }
        }
        return false;
    }

    /**
     * Returns whether the cause chain carries the given gRPC status code (from a gax or gRPC
     * exception).
     *
     * @param t the failure
     * @param code the status code to look for
     * @return whether the code is present in the chain
     */
    public static boolean hasCode(Throwable t, Status.Code code) {
        return ExceptionUtils.findThrowable(t, cause -> codeOf(cause) == code).isPresent();
    }

    /**
     * Returns the gax status code an append failure is counted under by the writers' error-class
     * metric, or {@code null} when the chain carries none — a response error synthesized by the
     * writer, or the SDK's callback-wait watchdog timeout, which is a plain {@code
     * RuntimeException}.
     *
     * <p>Deliberately separate from the routing predicates above, which read {@link Status.Code}
     * with gRPC-first precedence and feed typed code sets: the shared metric helper takes gax
     * codes, and converting the routing to them would churn the classifier for no gain (the base
     * module's do-not-converge decision). The <b>outermost</b> classifiable element wins, matching
     * {@link #classify}'s own first-match-in-chain rule, so the counter and the branch the writer
     * took name the same status.
     *
     * @param t the failure
     * @return the status code, or {@code null}
     */
    @Nullable
    static StatusCode.Code statusCode(Throwable t) {
        return ExceptionUtils.findThrowable(t, cause -> StatusCodes.codeOf(cause) != null)
                .map(StatusCodes::codeOf)
                .orElse(null);
    }

    /**
     * Returns whether the failure reports an append at an offset that already holds rows ({@link
     * Exceptions.OffsetAlreadyExists} or storage error {@code OFFSET_ALREADY_EXISTS}).
     *
     * <p>In the buffered-stream write path this is a success signal on retries (the original append
     * landed) and an abandon signal on the restore probe (the pre-crash attempt appended past the
     * restored offset).
     *
     * @param t the failure
     * @return whether the failure is an offset-already-exists error
     */
    public static boolean isOffsetAlreadyExists(Throwable t) {
        return ExceptionUtils.findThrowable(t, Exceptions.OffsetAlreadyExists.class).isPresent()
                || hasStorageErrorCode(
                        t, EnumSet.of(StorageError.StorageErrorCode.OFFSET_ALREADY_EXISTS));
    }

    /**
     * Returns whether the failure reports an append beyond the stream's current end ({@link
     * Exceptions.OffsetOutOfRange} or storage error {@code OFFSET_OUT_OF_RANGE}).
     *
     * @param t the failure
     * @return whether the failure is an offset-out-of-range error
     */
    public static boolean isOffsetOutOfRange(Throwable t) {
        return ExceptionUtils.findThrowable(t, Exceptions.OffsetOutOfRange.class).isPresent()
                || hasStorageErrorCode(
                        t, EnumSet.of(StorageError.StorageErrorCode.OFFSET_OUT_OF_RANGE));
    }

    /**
     * Returns whether the failure reports the {@code StreamWriter} as dead client-side. The stream
     * itself is unaffected — reopening a writer on it repairs the failure.
     *
     * <p>Two SDK exceptions mean this. {@link Exceptions.StreamWriterClosedException}: the {@code
     * StreamWriter} poisoned itself after a connection-level failure and every further append
     * through it fails fast. And {@link
     * Exceptions.MaximumRequestCallbackWaitTimeExceededException}: the SDK's connection watchdog
     * saw no response to a sent append within its hardcoded wait limit (5 minutes) and killed the
     * connection — the first in-flight append fails with this raw exception, every other one with
     * {@code StreamWriterClosedException}. The watchdog exception carries no gRPC status, so
     * without this predicate status-code classification would call the one failure of the storm
     * that reports the root cause terminal while all its siblings are repaired.
     *
     * @param t the failure
     * @return whether the failure is a client-side dead stream writer
     */
    public static boolean isWriterClosed(Throwable t) {
        return ExceptionUtils.findThrowable(
                        t,
                        cause ->
                                cause instanceof Exceptions.StreamWriterClosedException
                                        || cause
                                                instanceof
                                                Exceptions
                                                        .MaximumRequestCallbackWaitTimeExceededException)
                .isPresent();
    }

    /**
     * Returns whether a numeric gRPC status code (as embedded in {@code
     * AppendRowsResponse.getError()}) is transient. Unrecognized code values are not transient.
     *
     * @param codeValue the numeric gRPC status code
     * @return whether the code is transient
     */
    static boolean isTransientCode(int codeValue) {
        // fromCodeValue maps unrecognized values to UNKNOWN; the round-trip check keeps such
        // values out of the transient class.
        Status.Code code = Status.fromCodeValue(codeValue).getCode();
        return code.value() == codeValue && TRANSIENT_CODES.contains(code);
    }

    /** Returns the gRPC status code carried by a gax or gRPC exception, or {@code null}. */
    private static Status.Code codeOf(Throwable t) {
        if (t instanceof StatusRuntimeException) {
            return ((StatusRuntimeException) t).getStatus().getCode();
        }
        if (t instanceof ApiException) {
            try {
                return Status.Code.valueOf(((ApiException) t).getStatusCode().getCode().name());
            } catch (IllegalArgumentException e) {
                return null;
            }
        }
        return null;
    }

    /**
     * Names a configured Storage API endpoint as a possible cause of a masked {@code
     * PERMISSION_DENIED}, or returns nothing.
     *
     * <p>A Storage Write API endpoint in a region other than the table's dataset is answered with
     * the same masked {@code PERMISSION_DENIED} a missing table gets: measured in #1993's
     * real-service check of 2026-12-12, an append through {@code
     * bigquerystorage.us-east1.rep.googleapis.com} to an existing table in a {@code us-central1}
     * dataset was answered "Permission 'TABLES_UPDATE_DATA' denied on resource ... (or it may not
     * exist)". Under {@code CREATE_IF_NEEDED}, with the REST endpoint in the dataset's region, the
     * writers take that for a missing table, attempt a creation that the REST API answers with a
     * conflict, and fail only once the recovery budget is spent, with nothing that names the
     * endpoint. The two cannot be told apart from the answer, and the repair is kept for the
     * propagation window it exists for (#2497), so the failure names the endpoint instead. The gate
     * is {@link #isExistenceMasked(Throwable)}, any {@code PERMISSION_DENIED} without row details,
     * so the clause is conditional: it can also appear where the endpoint is not the cause, such as
     * a table whose creation propagates more slowly than the budget, or a denial an organization
     * policy or a service perimeter makes. It is used by both writers and by the buffered-stream
     * committer, whose flushes of restored committables can reach a changed endpoint before any
     * writer does.
     *
     * @param failure what the writer gave up on
     * @param endpoint the Storage API endpoint the writer appends through
     * @return the clause to append to the failure's message, or an empty string
     */
    public static String endpointHint(Throwable failure, ClientEndpoint endpoint) {
        if (endpoint.getServiceEndpoint() == null || !isExistenceMasked(failure)) {
            return "";
        }
        return "; if the table exists and the job's credentials can write to it, check the"
                + " configured Storage API endpoint "
                + endpoint
                + " (endpoint(...), or 'endpoint' in SQL): one in a region other than the"
                + " table's dataset is answered with this same PERMISSION_DENIED";
    }
}
