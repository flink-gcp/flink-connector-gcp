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

package io.github.flink.gcp.connector.spanner.table.sink;

import com.google.cloud.spanner.DatabaseClient;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Options;
import com.google.cloud.spanner.Statement;
import io.github.flink.gcp.connector.spanner.SpannerRpcPriority;
import io.github.flink.gcp.connector.spanner.SpannerTableName;
import io.github.flink.gcp.connector.spanner.sink.SpannerWriterOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class SpannerPartitionedDeleteTest {

    /** Deletes every row on a client that records the one call it answers. */
    private static List<Object> call(SpannerTableName table, SpannerWriterOptions options) {
        List<Object> arguments = new ArrayList<>();
        DatabaseClient client =
                (DatabaseClient)
                        Proxy.newProxyInstance(
                                SpannerPartitionedDeleteTest.class.getClassLoader(),
                                new Class<?>[] {DatabaseClient.class},
                                (proxy, method, args) -> {
                                    assertThat(method.getName())
                                            .isEqualTo("executePartitionedUpdate");
                                    arguments.addAll(List.of(args));
                                    return 3L;
                                });
        SpannerPartitionedDelete.execute(client, table, SpannerDeleteCondition.everyRow(), options);
        return arguments;
    }

    @ParameterizedTest
    @CsvSource(
            quoteCharacter = '\'',
            value = {
                "GOOGLE_STANDARD_SQL, order, `order`",
                "GOOGLE_STANDARD_SQL, sales.order, `sales`.`order`",
                "GOOGLE_STANDARD_SQL, a`b, `a\\`b`",
                "POSTGRESQL, order, \"public\".\"order\"",
                "POSTGRESQL, Sales.Order, \"Sales\".\"Order\"",
                "POSTGRESQL, a\"b, \"public\".\"a\"\"b\""
            })
    void theStatementQuotesEveryPartOfTheName(Dialect dialect, String apiName, String sqlName) {
        assertThat(
                        call(
                                        SpannerTableName.ofApiName(apiName, dialect),
                                        SpannerWriterOptions.builder().build())
                                .get(0))
                .isEqualTo(Statement.of("DELETE FROM " + sqlName + " WHERE true"));
    }

    @Test
    void theOptionsThatDescribeAWriteReachTheCall() {
        SpannerTableName table = SpannerTableName.ofApiName("t", Dialect.GOOGLE_STANDARD_SQL);

        assertThat(
                        (Object[])
                                call(
                                                table,
                                                SpannerWriterOptions.builder()
                                                        .rpcPriority(SpannerRpcPriority.LOW)
                                                        .excludeTxnFromChangeStreams(true)
                                                        .transactionTag("cleanup")
                                                        .build())
                                        .get(1))
                .usingRecursiveFieldByFieldElementComparator()
                .containsExactly(
                        Options.priority(Options.RpcPriority.LOW),
                        Options.excludeTxnFromChangeStreams(),
                        Options.tag("cleanup"));
        assertThat((Object[]) call(table, SpannerWriterOptions.builder().build()).get(1)).isEmpty();
    }
}
