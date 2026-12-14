package com.example.producer.model;

import java.time.Instant;

/**
 * Record stored in the producer's in-memory collection after publishing to RabbitMQ.
 */
public record PublishedOrderRecord(
        String exchange,
        String routingKey,
        String messageId,
        String correlationId,
        boolean confirmed,
        Instant publishedAt,
        String mode,
        OrderEvent event
) {

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String exchange;
        private String routingKey;
        private String messageId;
        private String correlationId;
        private boolean confirmed;
        private Instant publishedAt = Instant.now();
        private String mode;
        private OrderEvent event;

        private Builder() {
        }

        public Builder exchange(String exchange) {
            this.exchange = exchange;
            return this;
        }

        public Builder routingKey(String routingKey) {
            this.routingKey = routingKey;
            return this;
        }

        public Builder messageId(String messageId) {
            this.messageId = messageId;
            return this;
        }

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder confirmed(boolean confirmed) {
            this.confirmed = confirmed;
            return this;
        }

        public Builder publishedAt(Instant publishedAt) {
            this.publishedAt = publishedAt;
            return this;
        }

        public Builder mode(String mode) {
            this.mode = mode;
            return this;
        }

        public Builder event(OrderEvent event) {
            this.event = event;
            return this;
        }

        public PublishedOrderRecord build() {
            return new PublishedOrderRecord(exchange, routingKey, messageId, correlationId, confirmed, publishedAt, mode, event);
        }
    }
}
