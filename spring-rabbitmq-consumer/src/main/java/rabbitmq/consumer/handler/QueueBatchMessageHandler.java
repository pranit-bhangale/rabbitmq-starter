package rabbitmq.consumer.handler;

import org.jspecify.annotations.Nullable;
import rabbitmq.core.model.BatchMessageContext;
import rabbitmq.core.model.ExchangeType;
import rabbitmq.core.model.QueueType;

/**
 * Declarative batch RabbitMQ consumer handler receiving messages in batches.
 *
 * @param <V> payload type
 */
public interface QueueBatchMessageHandler<V> {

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

    void handle(BatchMessageContext<V> context);
}
