package rabbitmq.core.model;

import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Generic outbound message envelope sent through the RabbitMQ starter producer APIs.
 *
 * @param <V> payload type
 */
public record MessageEnvelope<V>(
        @Nullable String exchange,
        String routingKey,
        @Nullable V payload,
        Map<String, String> headers,
        @Nullable String correlationId,
        @Nullable String messageId,
        Instant timestamp,
        @Nullable Duration expiration,
        @Nullable Integer priority,
        boolean persistent
) {

    public MessageEnvelope {
        if (routingKey == null || routingKey.isBlank()) {
            throw new IllegalArgumentException("Routing key / destination queue must not be blank");
        }
        headers = headers == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
        if (timestamp == null) timestamp = Instant.now();
    }

    public static <V> MessageEnvelope<V> of(String routingKey, @Nullable V payload) {
        return MessageEnvelope.<V>builder(routingKey).payload(payload).build();
    }

    public static <V> MessageEnvelope<V> of(@Nullable String exchange, String routingKey, @Nullable V payload) {
        return MessageEnvelope.<V>builder(routingKey).exchange(exchange).payload(payload).build();
    }

    public static <V> Builder<V> builder(String routingKey) {
        return new Builder<>(routingKey);
    }

    public MessageEnvelope<V> withCorrelationId(String correlationId) {
        return toBuilder().correlationId(correlationId).build();
    }

    public MessageEnvelope<V> withHeaders(Map<String, String> enrichedHeaders) {
        return toBuilder().headers(enrichedHeaders).build();
    }

    public Builder<V> toBuilder() {
        return new Builder<V>(routingKey)
                .exchange(exchange)
                .payload(payload)
                .headers(headers)
                .correlationId(correlationId)
                .messageId(messageId)
                .timestamp(timestamp)
                .expiration(expiration)
                .priority(priority)
                .persistent(persistent);
    }

    public static final class Builder<V> {
        private final String routingKey;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private @Nullable String exchange;
        private @Nullable V payload;
        private @Nullable String correlationId;
        private @Nullable String messageId;
        private @Nullable Instant timestamp;
        private @Nullable Duration expiration;
        private @Nullable Integer priority;
        private boolean persistent = true;

        private Builder(String routingKey) {
            this.routingKey = routingKey;
        }

        public Builder<V> exchange(@Nullable String exchange) {
            this.exchange = exchange;
            return this;
        }

        public Builder<V> payload(@Nullable V payload) {
            this.payload = payload;
            return this;
        }

        public Builder<V> header(String name, String value) {
            if (name != null && value != null) this.headers.put(name, value);
            return this;
        }

        public Builder<V> headers(@Nullable Map<String, String> headers) {
            if (headers != null) this.headers.putAll(headers);
            return this;
        }

        public Builder<V> correlationId(@Nullable String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder<V> messageId(@Nullable String messageId) {
            this.messageId = messageId;
            return this;
        }

        public Builder<V> timestamp(@Nullable Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder<V> expiration(@Nullable Duration expiration) {
            this.expiration = expiration;
            return this;
        }

        public Builder<V> priority(@Nullable Integer priority) {
            this.priority = priority;
            return this;
        }

        public Builder<V> persistent(boolean persistent) {
            this.persistent = persistent;
            return this;
        }

        public MessageEnvelope<V> build() {
            return new MessageEnvelope<>(
                    exchange, routingKey, payload, headers,
                    correlationId, messageId, timestamp,
                    expiration, priority, persistent
            );
        }
    }
}
