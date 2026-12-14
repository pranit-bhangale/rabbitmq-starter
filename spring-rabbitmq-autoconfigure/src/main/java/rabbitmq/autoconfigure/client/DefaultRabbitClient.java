package rabbitmq.autoconfigure.client;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import rabbitmq.consumer.listener.RabbitMessageConsumer;
import rabbitmq.consumer.retry.DlqReprocessor;
import rabbitmq.core.client.ConsumerSubscription;
import rabbitmq.core.client.RabbitClient;
import rabbitmq.core.model.BatchMessageContext;
import rabbitmq.core.model.MessageContext;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.PublishResult;
import rabbitmq.producer.MessageProducer;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Default {@link RabbitClient} unifying synchronous and asynchronous producer, consumer,
 * one-shot poll, and DLQ replay operations behind one zero-boilerplate facade.
 */
@SuppressWarnings("unchecked")
public class DefaultRabbitClient implements RabbitClient {

    private final ObjectProvider<MessageProducer<Object>> producerProvider;
    private final ObjectProvider<RabbitMessageConsumer<Object>> consumerProvider;
    private final ObjectProvider<DlqReprocessor> dlqReprocessorProvider;

    public DefaultRabbitClient(
            ObjectProvider<MessageProducer<Object>> producerProvider,
            ObjectProvider<RabbitMessageConsumer<Object>> consumerProvider,
            ObjectProvider<DlqReprocessor> dlqReprocessorProvider
    ) {
        this.producerProvider = producerProvider;
        this.consumerProvider = consumerProvider;
        this.dlqReprocessorProvider = dlqReprocessorProvider;
    }

    @Override
    public <V> PublishResult<V> produce(MessageEnvelope<V> envelope, Duration timeout) {
        return this.<V>requireProducer().send(envelope, timeout);
    }

    @Override
    public <V> CompletableFuture<List<PublishResult<V>>> produceBatchAsync(List<MessageEnvelope<V>> envelopes) {
        return this.<V>requireProducer().sendBatchAsync(envelopes);
    }

    @Override
    public <V> PublishResult<V> produce(String queueOrRoutingKey, @Nullable V payload) {
        return this.<V>requireProducer().produce(queueOrRoutingKey, payload);
    }

    @Override
    public <V> PublishResult<V> produce(@Nullable String exchange, String routingKey, @Nullable V payload) {
        return this.<V>requireProducer().produce(exchange, routingKey, payload);
    }

    @Override
    public <V> PublishResult<V> produce(MessageEnvelope<V> envelope) {
        return this.<V>requireProducer().send(envelope);
    }

    @Override
    public <V> CompletableFuture<PublishResult<V>> produceAsync(String queueOrRoutingKey, @Nullable V payload) {
        return this.<V>requireProducer().produceAsync(queueOrRoutingKey, payload);
    }

    @Override
    public <V> CompletableFuture<PublishResult<V>> produceAsync(
            @Nullable String exchange, String routingKey, @Nullable V payload
    ) {
        return this.<V>requireProducer().produceAsync(exchange, routingKey, payload);
    }

    @Override
    public <V> CompletableFuture<PublishResult<V>> produceAsync(MessageEnvelope<V> envelope) {
        return this.<V>requireProducer().sendAsync(envelope);
    }

    @Override
    public <V> ConsumerSubscription consume(String queue, Consumer<MessageContext<V>> handler) {
        return this.<V>requireConsumer().consume(queue, null, null, handler);
    }

    @Override
    public <V> ConsumerSubscription consume(
            String queue, @Nullable Class<V> payloadType, Consumer<MessageContext<V>> handler
    ) {
        return this.<V>requireConsumer().consume(queue, null, payloadType, handler);
    }

    @Override
    public <V> ConsumerSubscription consume(
            String queue, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType, Consumer<MessageContext<V>> handler
    ) {
        return this.<V>requireConsumer().consume(queue, concurrency, payloadType, handler);
    }

    @Override
    public <V> ConsumerSubscription consumeAsync(
            String queue, Function<MessageContext<V>, CompletableFuture<Void>> asyncHandler
    ) {
        return this.<V>requireConsumer().consumeAsync(queue, null, null, asyncHandler);
    }

    @Override
    public <V> ConsumerSubscription consumeAsync(
            String queue, @Nullable Class<V> payloadType,
            Function<MessageContext<V>, CompletableFuture<Void>> asyncHandler
    ) {
        return this.<V>requireConsumer().consumeAsync(queue, null, payloadType, asyncHandler);
    }

    @Override
    public <V> ConsumerSubscription consumeAsync(
            String queue, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<MessageContext<V>, CompletableFuture<Void>> asyncHandler
    ) {
        return this.<V>requireConsumer().consumeAsync(queue, concurrency, payloadType, asyncHandler);
    }

    @Override
    public <V> ConsumerSubscription consumeBatch(
            String queue, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Consumer<BatchMessageContext<V>> batchHandler
    ) {
        return this.<V>requireConsumer().consumeBatch(queue, concurrency, payloadType, batchHandler);
    }

    @Override
    public <V> ConsumerSubscription consumeBatchAsync(
            String queue, @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<BatchMessageContext<V>, CompletableFuture<Void>> asyncBatchHandler
    ) {
        return this.<V>requireConsumer().consumeBatchAsync(queue, concurrency, payloadType, asyncBatchHandler);
    }

    @Override
    public <V> Optional<MessageContext<V>> pollOnce(String queue, Duration timeout) {
        return this.<V>requireConsumer().pollOnce(queue, null, timeout);
    }

    @Override
    public <V> Optional<MessageContext<V>> pollOnce(
            String queue, @Nullable Class<V> payloadType, Duration timeout
    ) {
        return this.<V>requireConsumer().pollOnce(queue, payloadType, timeout);
    }

    @Override
    public <V> CompletableFuture<Optional<MessageContext<V>>> pollOnceAsync(String queue, Duration timeout) {
        return this.<V>requireConsumer().pollOnceAsync(queue, null, timeout);
    }

    @Override
    public <V> CompletableFuture<Optional<MessageContext<V>>> pollOnceAsync(
            String queue, @Nullable Class<V> payloadType, Duration timeout
    ) {
        return this.<V>requireConsumer().pollOnceAsync(queue, payloadType, timeout);
    }

    @Override
    public int requeueFromDlq(String queue, int maxMessages) {
        DlqReprocessor reprocessor = dlqReprocessorProvider.getIfAvailable();
        if (reprocessor == null) {
            throw new IllegalStateException("DLQ reprocessor is unavailable because consumer is disabled.");
        }
        return reprocessor.requeue(queue, maxMessages);
    }

    private <V> RabbitMessageConsumer<V> requireConsumer() {
        RabbitMessageConsumer<Object> consumer = consumerProvider.getIfAvailable();
        if (consumer == null) {
            throw new IllegalStateException("RabbitMQ consumer is disabled. Set rabbitmq.starter.consumer.enabled=true (or omit it).");
        }
        return (RabbitMessageConsumer<V>) consumer;
    }

    private <V> MessageProducer<V> requireProducer() {
        MessageProducer<Object> producer = producerProvider.getIfAvailable();
        if (producer == null) {
            throw new IllegalStateException("RabbitMQ producer is disabled. Set rabbitmq.starter.producer.enabled=true (or omit it).");
        }
        return (MessageProducer<V>) producer;
    }
}
