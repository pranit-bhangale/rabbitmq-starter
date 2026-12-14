package rabbitmq.core.model;

import org.jspecify.annotations.Nullable;

import java.time.Instant;

/**
 * Result metadata returned after publishing a message to RabbitMQ.
 *
 * @param <V> payload type
 */
public record PublishResult<V>(
        @Nullable String exchange,
        String routingKey,
        @Nullable String messageId,
        @Nullable String correlationId,
        boolean confirmed,
        Instant timestamp,
        @Nullable V payload
) {

    public static <V> Builder<V> builder() {
        return new Builder<>();
    }

    public static final class Builder<V> {
        private @Nullable String exchange;
        private String routingKey;
        private @Nullable String messageId;
        private @Nullable String correlationId;
        private boolean confirmed;
        private Instant timestamp = Instant.now();
        private @Nullable V payload;

        private Builder() {
        }

        public Builder<V> exchange(@Nullable String exchange) {
            this.exchange = exchange;
            return this;
        }

        public Builder<V> routingKey(String routingKey) {
            this.routingKey = routingKey;
            return this;
        }

        public Builder<V> messageId(@Nullable String messageId) {
            this.messageId = messageId;
            return this;
        }

        public Builder<V> correlationId(@Nullable String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder<V> confirmed(boolean confirmed) {
            this.confirmed = confirmed;
            return this;
        }

        public Builder<V> timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder<V> payload(@Nullable V payload) {
            this.payload = payload;
            return this;
        }

        public PublishResult<V> build() {
            return new PublishResult<>(exchange, routingKey, messageId, correlationId, confirmed, timestamp, payload);
        }
    }
}
