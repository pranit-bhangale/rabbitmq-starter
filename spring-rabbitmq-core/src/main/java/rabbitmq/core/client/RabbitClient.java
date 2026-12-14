package rabbitmq.core.client;

import org.jspecify.annotations.Nullable;
import rabbitmq.core.model.BatchMessageContext;
import rabbitmq.core.model.MessageContext;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.PublishResult;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Unified zero-boilerplate client facade for RabbitMQ sync/async publishing,
 * programmatic sync/async/batch consumption, one-shot polling, and DLQ replay.
 */
public interface RabbitClient {

    <V> PublishResult<V> produce(MessageEnvelope<V> envelope, Duration timeout);

    <V> CompletableFuture<List<PublishResult<V>>> produceBatchAsync(List<MessageEnvelope<V>> envelopes);

    default <V> PublishResult<V> send(String queueOrRoutingKey, @Nullable V payload) {
        return produce(queueOrRoutingKey, payload);
    }

    <V> PublishResult<V> produce(String queueOrRoutingKey, @Nullable V payload);

    default <V> PublishResult<V> send(@Nullable String exchange, String routingKey, @Nullable V payload) {
        return produce(exchange, routingKey, payload);
    }

    <V> PublishResult<V> produce(@Nullable String exchange, String routingKey, @Nullable V payload);

    default <V> PublishResult<V> send(MessageEnvelope<V> envelope) {
        return produce(envelope);
    }

    <V> PublishResult<V> produce(MessageEnvelope<V> envelope);

    default <V> CompletableFuture<PublishResult<V>> sendAsync(String queueOrRoutingKey, @Nullable V payload) {
        return produceAsync(queueOrRoutingKey, payload);
    }

    <V> CompletableFuture<PublishResult<V>> produceAsync(String queueOrRoutingKey, @Nullable V payload);

    default <V> CompletableFuture<PublishResult<V>> sendAsync(
            @Nullable String exchange, String routingKey, @Nullable V payload
    ) {
        return produceAsync(exchange, routingKey, payload);
    }

    <V> CompletableFuture<PublishResult<V>> produceAsync(
            @Nullable String exchange, String routingKey, @Nullable V payload
    );

    default <V> CompletableFuture<PublishResult<V>> sendAsync(MessageEnvelope<V> envelope) {
        return produceAsync(envelope);
    }

    <V> CompletableFuture<PublishResult<V>> produceAsync(MessageEnvelope<V> envelope);

    <V> ConsumerSubscription consume(String queue, Consumer<MessageContext<V>> handler);

    <V> ConsumerSubscription consume(String queue, @Nullable Class<V> payloadType, Consumer<MessageContext<V>> handler);

    <V> ConsumerSubscription consume(
            String queue, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType, Consumer<MessageContext<V>> handler
    );

    <V> ConsumerSubscription consumeAsync(
            String queue, Function<MessageContext<V>, CompletableFuture<Void>> asyncHandler
    );

    <V> ConsumerSubscription consumeAsync(
            String queue, @Nullable Class<V> payloadType,
            Function<MessageContext<V>, CompletableFuture<Void>> asyncHandler
    );

    <V> ConsumerSubscription consumeAsync(
            String queue, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<MessageContext<V>, CompletableFuture<Void>> asyncHandler
    );

    <V> ConsumerSubscription consumeBatch(
            String queue, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Consumer<BatchMessageContext<V>> batchHandler
    );

    <V> ConsumerSubscription consumeBatchAsync(
            String queue, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<BatchMessageContext<V>, CompletableFuture<Void>> asyncBatchHandler
    );

    <V> Optional<MessageContext<V>> pollOnce(String queue, Duration timeout);

    <V> Optional<MessageContext<V>> pollOnce(String queue, @Nullable Class<V> payloadType, Duration timeout);

    <V> CompletableFuture<Optional<MessageContext<V>>> pollOnceAsync(String queue, Duration timeout);

    <V> CompletableFuture<Optional<MessageContext<V>>> pollOnceAsync(
            String queue, @Nullable Class<V> payloadType, Duration timeout
    );

    /**
     * Replays up to {@code maxMessages} dead-lettered messages from {@code <queue>.dlq} back to {@code queue},
     * resetting retry counters so they can be processed again.
     */
    int requeueFromDlq(String queue, int maxMessages);
}
