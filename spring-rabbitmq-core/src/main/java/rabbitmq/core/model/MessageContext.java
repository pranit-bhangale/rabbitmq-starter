package rabbitmq.core.model;

import org.jspecify.annotations.Nullable;
import org.springframework.amqp.core.Message;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Rich inbound RabbitMQ message context passed to consumer handlers.
 *
 * @param <V> payload type
 */
public record MessageContext<V>(
        String queue,
        @Nullable String exchange,
        @Nullable String routingKey,
        long deliveryTag,
        boolean redelivered,
        int retryCount,
        Instant timestamp,
        @Nullable V payload,
        Map<String, String> headers,
        @Nullable String correlationId,
        @Nullable String messageId,
        @Nullable Message rawMessage
) {

    public MessageContext {
        headers = headers == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
        if (timestamp == null) timestamp = Instant.now();
    }

    public static <V> Builder<V> builder() {
        return new Builder<>();
    }

    public @Nullable String header(String name) {
        return headers.get(name);
    }

    public static final class Builder<V> {
        private final Map<String, String> headers = new LinkedHashMap<>();
        private String queue;
        private @Nullable String exchange;
        private @Nullable String routingKey;
        private long deliveryTag;
        private boolean redelivered;
        private int retryCount;
        private Instant timestamp = Instant.now();
        private @Nullable V payload;
        private @Nullable String correlationId;
        private @Nullable String messageId;
        private @Nullable Message rawMessage;

        private Builder() {
        }

        public Builder<V> queue(String queue) {
            this.queue = queue;
            return this;
        }

        public Builder<V> exchange(@Nullable String exchange) {
            this.exchange = exchange;
            return this;
        }

        public Builder<V> routingKey(@Nullable String routingKey) {
            this.routingKey = routingKey;
            return this;
        }

        public Builder<V> deliveryTag(long deliveryTag) {
            this.deliveryTag = deliveryTag;
            return this;
        }

        public Builder<V> redelivered(boolean redelivered) {
            this.redelivered = redelivered;
            return this;
        }

        public Builder<V> retryCount(int retryCount) {
            this.retryCount = retryCount;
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

        public Builder<V> rawMessage(@Nullable Message rawMessage) {
            this.rawMessage = rawMessage;
            return this;
        }

        public MessageContext<V> build() {
            return new MessageContext<>(
                    queue, exchange, routingKey, deliveryTag,
                    redelivered, retryCount, timestamp, payload,
                    headers, correlationId, messageId, rawMessage
            );
        }
    }
}
