package rabbitmq.producer;

import org.jspecify.annotations.Nullable;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.PublishResult;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Generic RabbitMQ producer SPI supporting synchronous and asynchronous ({@link CompletableFuture}) publishing.
 *
 * @param <V> payload type
 */
public interface MessageProducer<V> {

    PublishResult<V> send(MessageEnvelope<V> envelope, Duration timeout);

    PublishResult<V> send(MessageEnvelope<V> envelope);

    CompletableFuture<PublishResult<V>> sendAsync(MessageEnvelope<V> envelope);

    CompletableFuture<List<PublishResult<V>>> sendBatchAsync(List<MessageEnvelope<V>> envelopes);

    default PublishResult<V> produce(String queueOrRoutingKey, @Nullable V payload) {
        return send(MessageEnvelope.of(queueOrRoutingKey, payload));
    }

    default PublishResult<V> produce(@Nullable String exchange, String routingKey, @Nullable V payload) {
        return send(MessageEnvelope.of(exchange, routingKey, payload));
    }

    default CompletableFuture<PublishResult<V>> produceAsync(String queueOrRoutingKey, @Nullable V payload) {
        return sendAsync(MessageEnvelope.of(queueOrRoutingKey, payload));
    }

    default CompletableFuture<PublishResult<V>> produceAsync(
            @Nullable String exchange, String routingKey, @Nullable V payload
    ) {
        return sendAsync(MessageEnvelope.of(exchange, routingKey, payload));
    }
}
