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

package io.github.flink.gcp.connector.cloudtasks.sink.writer;

import org.apache.flink.annotation.Internal;
import org.apache.flink.util.ExceptionUtils;

import com.google.api.gax.rpc.StatusCode;
import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.rpc.StatusCodes;

import javax.annotation.Nullable;

import java.util.EnumSet;
import java.util.Set;

/** Classifies status codes reported by failed Cloud Tasks creations. */
@Internal
public final class CloudTasksErrorClassifier {

    /**
     * Statuses the sink retries on its main budget; a chain carrying one is never data-shaped.
     *
     * <p>{@code INTERNAL} is among them although no generated Cloud Tasks retry policy includes it:
     * a named create retried after one resolves to {@code OK} or {@code ALREADY_EXISTS}, and an
     * unnamed one may duplicate, which at-least-once accepts, whereas failing the job would restart
     * it from its last checkpoint over a single server-side error (ADR-0048).
     *
     * <p>{@code CANCELLED} is among them by the same reasoning. The sink cancelling its own create
     * never reaches this classifier as that status: gax completes a future its caller cancelled
     * with a {@code CancellationException}, which carries no status. While the sink runs, a {@code
     * CANCELLED} here is therefore the call's, such as a stream the peer reset after the request
     * was sent.
     */
    private static final Set<StatusCode.Code> TRANSIENT_CODES =
            EnumSet.of(
                    StatusCode.Code.UNAVAILABLE,
                    StatusCode.Code.DEADLINE_EXCEEDED,
                    StatusCode.Code.RESOURCE_EXHAUSTED,
                    StatusCode.Code.INTERNAL,
                    StatusCode.Code.CANCELLED);

    private CloudTasksErrorClassifier() {}

    /**
     * Returns the status code the failure carries: the first element of the cause chain {@link
     * StatusCodes#codeOf(Throwable)} can classify.
     *
     * @param throwable the failure reported by the creation future
     * @return the outermost classifiable status, or {@code null} when the chain carries none
     */
    @Nullable
    public static StatusCode.Code statusCode(Throwable throwable) {
        return firstMatching(throwable, null);
    }

    /**
     * Returns the first transient status anywhere in the cause chain.
     *
     * <p>This lookup deliberately scans past an outer non-transient status, so a failure carrying
     * service instability anywhere is never treated as data-shaped.
     *
     * @param throwable the failure reported by the creation future
     * @return the first transient status, or {@code null} when the chain carries none
     */
    @Nullable
    public static StatusCode.Code transientCode(Throwable throwable) {
        return firstMatching(throwable, TRANSIENT_CODES);
    }

    /**
     * Returns the first status code in the cause chain that is one of {@code codes}, or {@code
     * null} when the chain carries none; a null {@code codes} accepts any classifiable status.
     */
    @Nullable
    private static StatusCode.Code firstMatching(
            Throwable throwable, @Nullable Set<StatusCode.Code> codes) {
        return ExceptionUtils.findThrowable(
                        throwable,
                        t -> {
                            StatusCode.Code code = StatusCodes.codeOf(t);
                            return code != null && (codes == null || codes.contains(code));
                        })
                .map(StatusCodes::codeOf)
                .orElse(null);
    }

    /**
     * Names a configured endpoint in a failure message that keeps no cause.
     *
     * <p>The committer's failures drop the vendor exception, which can echo request contents, so
     * the host a client could not reach would otherwise appear only in grpc-java's own log lines.
     * The endpoint is the job's own configuration, not request content, so naming it keeps that
     * rule. A production endpoint is named with its host and port, which its parser has checked
     * carry no user information. An emulator is named only as one: its target is a gRPC target that
     * may carry user information, encoded or not, and query text, so no part of it can be repeated
     * safely or shown to be the host the channel dials. The default endpoint is not named, since it
     * is not a setting the operator could have got wrong.
     *
     * @param endpoint the endpoint the client reaches
     * @return {@code ", endpoint=<host:port>"} for a production endpoint, {@code ",
     *     endpoint=emulator"} for an emulator, otherwise empty
     */
    public static String endpointClause(ClientEndpoint endpoint) {
        if (endpoint.isEmulator()) {
            return ", endpoint=emulator";
        }
        return endpoint.getServiceEndpoint() == null ? "" : ", endpoint=" + endpoint;
    }
}
