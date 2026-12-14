package rabbitmq.consumer.handler;

import org.jspecify.annotations.Nullable;
import rabbitmq.core.model.ExchangeType;
import rabbitmq.core.model.MessageContext;
import rabbitmq.core.model.QueueType;

/**
 * Declarative zero-boilerplate synchronous RabbitMQ consumer handler.
 * Clients register a Spring bean implementing this interface and only specify {@link #queue()};
 * queue/DLQ/retry topology, deserialization, virtual-thread execution, retry, and DLQ routing are auto-wired.
 *
 * @param <V> payload type
 */
public interface QueueMessageHandler<V> {

    String queue();

    default @Nullable String exchange() {
        return null;
    }

    default ExchangeType exchangeType() {
        return ExchangeType.DIRECT;
    }

    default @Nullable String routingKey() {
        return null;
    }

    default boolean durable() {
        return true;
    }

    default QueueType queueType() {
        return QueueType.CLASSIC;
    }

    default boolean dlqEnabled() {
        return true;
    }

    default @Nullable Integer concurrency() {
        return null;
    }

    default @Nullable Class<V> payloadType() {
        return null;
    }

    void handle(MessageContext<V> context);
}
