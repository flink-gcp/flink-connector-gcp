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

package io.github.flink.gcp.connector.cloudtasks.sink.serializer;

import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.serialization.SimpleStringSchema;

import com.google.cloud.tasks.v2.HttpMethod;
import com.google.cloud.tasks.v2.HttpRequest;
import com.google.cloud.tasks.v2.RetryConfig;
import com.google.cloud.tasks.v2.Task;
import com.google.protobuf.Duration;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link HttpTargetSerializationSchema}. */
class HttpTargetSerializationSchemaTest {

    private static final String URL = "https://api.example.com/v1/orders";

    @Test
    void producesAPostTaskWithTheSerializedBodyAndNoName() throws Exception {
        Task task = schema().serialize("order-1");

        HttpRequest request = task.getHttpRequest();
        assertThat(request.getUrl()).isEqualTo(URL);
        assertThat(request.getHttpMethod()).isEqualTo(HttpMethod.POST);
        assertThat(request.getBody().toStringUtf8()).isEqualTo("order-1");
        assertThat(request.getHeadersMap()).isEmpty();
        assertThat(request.hasOidcToken()).isFalse();
        assertThat(request.hasOauthToken()).isFalse();
        // Naming belongs to the sink, which hashes the extracted key.
        assertThat(task.getName()).isEmpty();
    }

    @Test
    void appliesTheConfiguredMethodAndHeaders() throws Exception {
        Map<String, String> headers = new HashMap<>();
        headers.put("Content-Type", "application/json");
        headers.put("X-Trace", "abc");

        Task task =
                schema().withMethod(HttpMethod.PUT)
                        .withHeaders(element -> headers)
                        .serialize("order-1");

        assertThat(task.getHttpRequest().getHttpMethod()).isEqualTo(HttpMethod.PUT);
        assertThat(task.getHttpRequest().getHeadersMap()).containsAllEntriesOf(headers);
    }

    @Test
    void sendsNoBodyUnderAMethodThatForbidsOne() throws Exception {
        // Cloud Tasks allows a body only on POST, PUT and PATCH, and rejects a task that carries
        // one under any other method — so the body schema goes unused rather than failing every
        // task at the service.
        assertThat(
                        schema().withMethod(HttpMethod.GET)
                                .serialize("order-1")
                                .getHttpRequest()
                                .getBody())
                .isEmpty();
        assertThat(
                        schema().withMethod(HttpMethod.DELETE)
                                .serialize("order-1")
                                .getHttpRequest()
                                .getBody())
                .isEmpty();
        assertThat(
                        schema().withMethod(HttpMethod.PATCH)
                                .serialize("order-1")
                                .getHttpRequest()
                                .getBody()
                                .toStringUtf8())
                .isEqualTo("order-1");
    }

    @Test
    void toleratesAnEmptyOrAbsentHeaderExtraction() throws Exception {
        assertThat(
                        schema().withHeaders(element -> null)
                                .serialize("x")
                                .getHttpRequest()
                                .getHeadersMap())
                .isEmpty();
        assertThat(
                        schema().withHeaders(element -> Collections.emptyMap())
                                .serialize("x")
                                .getHttpRequest()
                                .getHeadersMap())
                .isEmpty();
    }

    @Test
    void rejectsNullHeaderKeysAndValues() {
        Map<String, String> nullValue = new HashMap<>();
        nullValue.put("X-Trace", null);

        assertThatThrownBy(() -> schema().withHeaders(element -> nullValue).serialize("x"))
                .isInstanceOf(NullPointerException.class)
                .hasMessageContaining("X-Trace");
    }

    @Test
    void reportsANullBodyAsAFailureRatherThanASkip() {
        // Flink's SerializationSchema contract has no null in it, so a null body is a broken
        // format, not the sink's skip convention — reading it as a skip would silently drop every
        // record such a format failed on.
        CloudTasksSerializationSchema<String> schema =
                CloudTasksSerializationSchema.httpTarget(URL).withBody(new NullReturningSchema());

        assertThatThrownBy(() -> schema.serialize("order-1"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining(NullReturningSchema.class.getName())
                .hasMessageContaining("returned null");
    }

    @Test
    void resolvesTheUrlPerRecord() throws Exception {
        HttpTargetSerializationSchema<String> schema =
                schema().withUrl(element -> URL + "/" + element);

        assertThat(schema.serialize("order-1").getHttpRequest().getUrl())
                .isEqualTo(URL + "/order-1");
    }

    @Test
    void rejectsAnExtractedUrlThatIsNotAbsoluteHttp() {
        HttpTargetSerializationSchema<String> schema =
                schema().withUrl(element -> "/v1/orders/" + element);

        assertThatThrownBy(() -> schema.serialize("order-1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("absolute http");
    }

    @Test
    void appliesAnOidcToken() throws Exception {
        Task task =
                schema().withOidcToken("dispatcher@my-project.iam.gserviceaccount.com")
                        .serialize("order-1");

        assertThat(task.getHttpRequest().getOidcToken().getServiceAccountEmail())
                .isEqualTo("dispatcher@my-project.iam.gserviceaccount.com");
        assertThat(task.getHttpRequest().getOidcToken().getAudience()).isEmpty();
    }

    @Test
    void appliesAnOAuthTokenWithItsScope() throws Exception {
        Task task =
                schema().withOAuthToken("caller@my-project.iam.gserviceaccount.com", "scope")
                        .serialize("order-1");

        assertThat(task.getHttpRequest().getOauthToken().getServiceAccountEmail())
                .isEqualTo("caller@my-project.iam.gserviceaccount.com");
        assertThat(task.getHttpRequest().getOauthToken().getScope()).isEqualTo("scope");
    }

    @Test
    void rejectsSettingBothTokenTypes() {
        // The underlying field is a proto oneof, and the target decides which token applies.
        assertThatThrownBy(() -> schema().withOidcToken("a@b.com").withOAuthToken("a@b.com"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("oneof");
        assertThatThrownBy(() -> schema().withOAuthToken("a@b.com").withOidcToken("a@b.com"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("oneof");
    }

    @Test
    void layeringReturnsANewSchemaAndLeavesTheOriginalAlone() throws Exception {
        HttpTargetSerializationSchema<String> base = schema();
        HttpTargetSerializationSchema<String> layered = base.withMethod(HttpMethod.GET);

        assertThat(layered).isNotSameAs(base);
        assertThat(base.serialize("x").getHttpRequest().getHttpMethod()).isEqualTo(HttpMethod.POST);
        assertThat(layered.serialize("x").getHttpRequest().getHttpMethod())
                .isEqualTo(HttpMethod.GET);
    }

    @Test
    void leavesTheRetryConfigUnsetUnlessOneIsGiven() throws Exception {
        // An absent field 12 lets the queue's policy apply. A present one, even empty, replaces it
        // with the task's, whose unset fields Cloud Tasks fills with its own defaults.
        assertThat(schema().serialize("x").hasRetryConfig()).isFalse();
    }

    @Test
    void setsTheGivenRetryConfigOnEveryTaskAndKeepsItThroughLaterLayers() throws Exception {
        RetryConfig retry =
                RetryConfig.newBuilder()
                        .setMaxAttempts(5)
                        .setMinBackoff(Duration.newBuilder().setSeconds(2))
                        .build();

        HttpTargetSerializationSchema<String> layered =
                schema().withRetryConfig(retry)
                        .withMethod(HttpMethod.PUT)
                        .withUrl(element -> URL + "/" + element)
                        .withHeaders(element -> Map.of("X-Trace", element))
                        .withOidcToken("dispatcher@p.iam.gserviceaccount.com");

        assertThat(layered.serialize("a").getRetryConfig()).isEqualTo(retry);
        assertThat(
                        schema().withRetryConfig(retry)
                                .withOAuthToken("dispatcher@p.iam.gserviceaccount.com")
                                .serialize("b")
                                .getRetryConfig())
                .isEqualTo(retry);
    }

    @Test
    void settingTheRetryConfigKeepsEveryEarlierLayer() throws Exception {
        RetryConfig retry = RetryConfig.newBuilder().setMaxAttempts(5).build();

        HttpRequest oidc =
                schema().withMethod(HttpMethod.PUT)
                        .withUrl(element -> URL + "/" + element)
                        .withHeaders(element -> Map.of("X-Trace", element))
                        .withOidcToken("dispatcher@p.iam.gserviceaccount.com", "aud")
                        .withRetryConfig(retry)
                        .serialize("a")
                        .getHttpRequest();
        HttpRequest oauth =
                schema().withOAuthToken("dispatcher@p.iam.gserviceaccount.com", "scope")
                        .withRetryConfig(retry)
                        .serialize("b")
                        .getHttpRequest();

        assertThat(oidc.getHttpMethod()).isEqualTo(HttpMethod.PUT);
        assertThat(oidc.getUrl()).isEqualTo(URL + "/a");
        assertThat(oidc.getHeadersMap()).containsEntry("X-Trace", "a");
        assertThat(oidc.getBody().toStringUtf8()).isEqualTo("a");
        assertThat(oidc.getOidcToken().getServiceAccountEmail())
                .isEqualTo("dispatcher@p.iam.gserviceaccount.com");
        assertThat(oidc.getOidcToken().getAudience()).isEqualTo("aud");
        assertThat(oauth.getOauthToken().getServiceAccountEmail())
                .isEqualTo("dispatcher@p.iam.gserviceaccount.com");
        assertThat(oauth.getOauthToken().getScope()).isEqualTo("scope");
    }

    @Test
    void forwardsAPartialRetryConfigWithoutCompletingIt() throws Exception {
        RetryConfig partial = RetryConfig.newBuilder().setMaxAttempts(2).build();

        Task task = schema().withRetryConfig(partial).serialize("x");

        assertThat(task.getRetryConfig()).isEqualTo(partial);
        assertThat(task.getRetryConfig().hasMinBackoff()).isFalse();
    }

    @Test
    void sendsAnExplicitlyEmptyRetryConfigRatherThanOmittingIt() throws Exception {
        // An empty configuration asks for Cloud Tasks' defaults; omitting it keeps the queue's.
        Task task = schema().withRetryConfig(RetryConfig.getDefaultInstance()).serialize("x");

        assertThat(task.hasRetryConfig()).isTrue();
        assertThat(task.getRetryConfig()).isEqualTo(RetryConfig.getDefaultInstance());
    }

    @Test
    void rejectsARetryConfigOutsideTheDocumentedRanges() {
        assertThatThrownBy(() -> schema().withRetryConfig(null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("retryConfig must not be null");
        assertThatThrownBy(
                        () ->
                                schema().withRetryConfig(
                                                RetryConfig.newBuilder()
                                                        .setMaxAttempts(-2)
                                                        .build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryConfig.max_attempts");
        assertThatThrownBy(
                        () ->
                                schema().withRetryConfig(
                                                RetryConfig.newBuilder()
                                                        .setMaxBackoff(
                                                                Duration.newBuilder()
                                                                        .setSeconds(-1))
                                                        .build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryConfig.max_backoff");
    }

    @Test
    void rejectsAMalformedTargetUrl() {
        assertThatThrownBy(() -> CloudTasksSerializationSchema.httpTarget("api.example.com"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CloudTasksSerializationSchema.httpTarget("  "))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsAMissingBodySchema() {
        assertThatThrownBy(() -> CloudTasksSerializationSchema.httpTarget(URL).withBody(null))
                .isInstanceOf(NullPointerException.class);
    }

    private static HttpTargetSerializationSchema<String> schema() {
        return CloudTasksSerializationSchema.httpTarget(URL).withBody(new SimpleStringSchema());
    }

    /** A body schema breaking Flink's contract by returning no bytes. */
    private static final class NullReturningSchema implements SerializationSchema<String> {

        private static final long serialVersionUID = 1L;

        @Override
        public byte[] serialize(String element) {
            return null;
        }
    }
}
