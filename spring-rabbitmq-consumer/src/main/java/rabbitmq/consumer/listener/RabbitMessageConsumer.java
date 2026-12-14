package rabbitmq.consumer.listener;

import org.jspecify.annotations.Nullable;
import rabbitmq.core.client.ConsumerSubscription;
import rabbitmq.core.model.BatchMessageContext;
import rabbitmq.core.model.MessageContext;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Programmatic RabbitMQ consumer SPI supporting synchronous, asynchronous
 * ({@link CompletableFuture}), batch, and one-shot virtual-thread consumption.
 *
 * @param <V> payload type
 */
public interface RabbitMessageConsumer<V> {

    ConsumerSubscription consume(
            String queue,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Consumer<MessageContext<V>> handler
    );

    ConsumerSubscription consumeAsync(
            String queue,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<MessageContext<V>, CompletableFuture<Void>> asyncHandler
    );

    ConsumerSubscription consumeBatch(
            String queue,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Consumer<BatchMessageContext<V>> batchHandler
    );

    ConsumerSubscription consumeBatchAsync(
            String queue,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<BatchMessageContext<V>, CompletableFuture<Void>> asyncBatchHandler
    );

    Optional<MessageContext<V>> pollOnce(
            String queue,
            @Nullable Class<V> payloadType,
            Duration timeout
    );

    CompletableFuture<Optional<MessageContext<V>>> pollOnceAsync(
            String queue,
            @Nullable Class<V> payloadType,
            Duration timeout
    );
}
