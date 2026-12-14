package rabbitmq.consumer.handler;

import org.jspecify.annotations.Nullable;
import rabbitmq.core.model.ExchangeType;
import rabbitmq.core.model.MessageContext;
import rabbitmq.core.model.QueueType;

import java.util.concurrent.CompletableFuture;

/**
 * Asynchronous {@link CompletableFuture}-based declarative RabbitMQ consumer handler.
 *
 * @param <V> payload type
 */
public interface AsyncQueueMessageHandler<V> {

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

    CompletableFuture<Void> handleAsync(MessageContext<V> context);
}
