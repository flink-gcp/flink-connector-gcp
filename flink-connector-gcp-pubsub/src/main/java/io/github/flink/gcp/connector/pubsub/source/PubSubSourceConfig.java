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

package io.github.flink.gcp.connector.pubsub.source;

import org.apache.flink.annotation.Internal;

import io.github.flink.gcp.connector.base.rpc.ClientEndpoint;
import io.github.flink.gcp.connector.base.tracing.OpenTelemetrySupplier;
import io.github.flink.gcp.connector.pubsub.source.serializer.PubSubDeserializationSchema;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Immutable configuration of a Pub/Sub source, assembled by {@link PubSubSourceBuilder} and shipped
 * in the job graph.
 *
 * @param <T> type of the records produced by the source
 */
@Internal
public final class PubSubSourceConfig<T> implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * How many restore-deduplication ledger batches the enumerator keeps in flight across a
     * source's readers when the builder sets none.
     *
     * <p>Sized for a large ledger; ADR-0198 records the restores and measurements behind it.
     */
    public static final int DEFAULT_RESTORE_DEDUPLICATION_MAX_BATCHES_IN_FLIGHT = 32;

    private final List<SubscriptionDestination> subscriptions;
    private final Map<SubscriptionDestination, SubscriptionCreateOptions> createOptions;
    private final PubSubDeserializationSchema<T> deserializationSchema;
    private final OrderingMode orderingMode;
    private final PubSubSubscriberOptions subscriberOptions;
    private final DeserializationFailurePolicy deserializationFailurePolicy;
    private final PubSubStartPosition startPosition;
    @Nullable private final String serviceAccountKeyFile;
    private final ClientEndpoint endpoint;
    @Nullable private final OpenTelemetrySupplier openTelemetrySupplier;
    @Nullable private final Duration restoreDeduplicationTtl;
    private final int restoreDeduplicationMaxBatchesInFlight;

    PubSubSourceConfig(
            List<SubscriptionDestination> subscriptions,
            Map<SubscriptionDestination, SubscriptionCreateOptions> createOptions,
            PubSubDeserializationSchema<T> deserializationSchema,
            OrderingMode orderingMode,
            PubSubSubscriberOptions subscriberOptions,
            DeserializationFailurePolicy deserializationFailurePolicy,
            PubSubStartPosition startPosition,
            @Nullable String serviceAccountKeyFile,
            ClientEndpoint endpoint,
            @Nullable OpenTelemetrySupplier openTelemetrySupplier,
            @Nullable Duration restoreDeduplicationTtl,
            int restoreDeduplicationMaxBatchesInFlight) {
        this.subscriptions = subscriptions;
        this.createOptions = createOptions;
        this.deserializationSchema = deserializationSchema;
        this.orderingMode = orderingMode;
        this.subscriberOptions = subscriberOptions;
        this.deserializationFailurePolicy = deserializationFailurePolicy;
        this.startPosition = startPosition;
        this.serviceAccountKeyFile = serviceAccountKeyFile;
        this.endpoint = endpoint;
        this.openTelemetrySupplier = openTelemetrySupplier;
        this.restoreDeduplicationTtl = restoreDeduplicationTtl;
        this.restoreDeduplicationMaxBatchesInFlight = restoreDeduplicationMaxBatchesInFlight;
    }

    /**
     * Returns how long a restored deduplication ledger is kept, or {@code null} when restore
     * deduplication is off. The builder resolves the default, so a set value is always concrete.
     */
    @Nullable
    public Duration getRestoreDeduplicationTtl() {
        return restoreDeduplicationTtl;
    }

    /**
     * Returns how many restore-deduplication ledger batches the enumerator keeps in flight across
     * the source's readers. The builder resolves the default, so the value is always positive.
     */
    public int getRestoreDeduplicationMaxBatchesInFlight() {
        return restoreDeduplicationMaxBatchesInFlight;
    }

    /** Returns the subscriptions to consume, in assignment order. */
    public List<SubscriptionDestination> getSubscriptions() {
        return subscriptions;
    }

    /**
     * Returns the settings each subscription is created with if it is absent, keyed by
     * subscription. A subscription missing from this map must already exist.
     */
    public Map<SubscriptionDestination, SubscriptionCreateOptions> getCreateOptions() {
        return createOptions;
    }

    /** Returns where the source starts consuming. */
    public PubSubStartPosition getStartPosition() {
        return startPosition;
    }

    /** Returns the deserialization schema. */
    public PubSubDeserializationSchema<T> getDeserializationSchema() {
        return deserializationSchema;
    }

    /** Returns the ordering mode. */
    public OrderingMode getOrderingMode() {
        return orderingMode;
    }

    /** Returns the subscriber tuning options. */
    public PubSubSubscriberOptions getSubscriberOptions() {
        return subscriberOptions;
    }

    /** Returns what to do with a message the deserialization schema cannot convert. */
    public DeserializationFailurePolicy getDeserializationFailurePolicy() {
        return deserializationFailurePolicy;
    }

    /** Returns the service-account key-file path, or {@code null} for ADC. */
    @Nullable
    public String getServiceAccountKeyFile() {
        return serviceAccountKeyFile;
    }

    /** Returns where the source's clients send their calls. */
    public ClientEndpoint getEndpoint() {
        return endpoint;
    }

    /**
     * Returns the supplier of the instance the client records its spans into, or {@code null} when
     * OpenTelemetry tracing is off.
     */
    @Nullable
    public OpenTelemetrySupplier getOpenTelemetrySupplier() {
        return openTelemetrySupplier;
    }
}
