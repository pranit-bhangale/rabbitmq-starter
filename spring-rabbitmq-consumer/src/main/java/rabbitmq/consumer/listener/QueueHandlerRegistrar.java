package rabbitmq.consumer.listener;

import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.SmartInitializingSingleton;
import rabbitmq.consumer.handler.AsyncQueueMessageHandler;
import rabbitmq.consumer.handler.QueueBatchMessageHandler;
import rabbitmq.consumer.handler.QueueMessageHandler;
import rabbitmq.core.client.ConsumerSubscription;
import rabbitmq.core.model.ExchangeType;
import rabbitmq.core.model.QueueDefinition;
import rabbitmq.core.model.QueueType;
import rabbitmq.core.topology.DestinationNameResolver;
import rabbitmq.core.topology.RabbitTopologyProvisioner;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Automatically provisions queue/DLQ/retry topology and starts containers for all
 * {@link QueueMessageHandler}, {@link AsyncQueueMessageHandler}, and {@link QueueBatchMessageHandler} beans.
 */
public class QueueHandlerRegistrar<V> implements SmartInitializingSingleton, DisposableBean {

    private final RabbitMessageConsumer<V> messageConsumer;
    private final DestinationNameResolver destinationNameResolver;
    private final @Nullable RabbitTopologyProvisioner topologyProvisioner;
    private final List<QueueMessageHandler<?>> handlers;
    private final List<AsyncQueueMessageHandler<?>> asyncHandlers;
    private final List<QueueBatchMessageHandler<?>> batchHandlers;
    private final List<ConsumerSubscription> subscriptions = new CopyOnWriteArrayList<>();

    public QueueHandlerRegistrar(
            RabbitMessageConsumer<V> messageConsumer,
            DestinationNameResolver destinationNameResolver,
            @Nullable RabbitTopologyProvisioner topologyProvisioner,
            List<? extends QueueMessageHandler<?>> handlers,
            List<? extends AsyncQueueMessageHandler<?>> asyncHandlers,
            List<? extends QueueBatchMessageHandler<?>> batchHandlers
    ) {
        this.messageConsumer = messageConsumer;
        this.destinationNameResolver = destinationNameResolver;
        this.topologyProvisioner = topologyProvisioner;
        this.handlers = handlers == null ? List.of() : List.copyOf(handlers);
        this.asyncHandlers = asyncHandlers == null ? List.of() : List.copyOf(asyncHandlers);
        this.batchHandlers = batchHandlers == null ? List.of() : List.copyOf(batchHandlers);
    }

    @Override
    @SuppressWarnings("unchecked")
    public void afterSingletonsInstantiated() {
        for (QueueMessageHandler<?> rawHandler : handlers) {
            QueueMessageHandler<V> handler = (QueueMessageHandler<V>) rawHandler;
            provisionTopology(
                    handler.queue(), handler.exchange(), handler.exchangeType(),
                    handler.routingKey(), handler.durable(), handler.queueType(),
                    handler.dlqEnabled(), handler.payloadType()
            );
            subscriptions.add(messageConsumer.consume(
                    handler.queue(), handler.concurrency(),
                    handler.payloadType(), handler::handle
            ));
        }
        for (AsyncQueueMessageHandler<?> rawHandler : asyncHandlers) {
            AsyncQueueMessageHandler<V> handler = (AsyncQueueMessageHandler<V>) rawHandler;
            provisionTopology(
                    handler.queue(), handler.exchange(), handler.exchangeType(),
                    handler.routingKey(), handler.durable(), handler.queueType(),
                    handler.dlqEnabled(), handler.payloadType()
            );
            subscriptions.add(messageConsumer.consumeAsync(
                    handler.queue(), handler.concurrency(),
                    handler.payloadType(), handler::handleAsync
            ));
        }
        for (QueueBatchMessageHandler<?> rawHandler : batchHandlers) {
            QueueBatchMessageHandler<V> handler = (QueueBatchMessageHandler<V>) rawHandler;
            provisionTopology(
                    handler.queue(), handler.exchange(), handler.exchangeType(),
                    handler.routingKey(), handler.durable(), handler.queueType(),
                    handler.dlqEnabled(), handler.payloadType()
            );
            subscriptions.add(messageConsumer.consumeBatch(
                    handler.queue(), handler.concurrency(),
                    handler.payloadType(), handler::handle
            ));
        }
    }

    private void provisionTopology(
            String queue,
            @Nullable String exchange,
            ExchangeType exchangeType,
            @Nullable String routingKey,
            boolean durable,
            QueueType queueType,
            boolean dlqEnabled,
            @Nullable Class<?> payloadType
    ) {
        if (topologyProvisioner == null) return;
        String physicalQueue = destinationNameResolver.resolve(queue);
        boolean special = topologyProvisioner.isDeadLetterOrRetryQueue(physicalQueue);
        QueueDefinition definition = QueueDefinition.builder(physicalQueue)
                .exchange(exchange)
                .exchangeType(exchangeType)
                .routingKey(routingKey != null && !routingKey.isBlank() ? routingKey : physicalQueue)
                .durable(durable)
                .queueType(queueType)
                .payloadType(payloadType)
                .dlqEnabled(dlqEnabled && !special)
                .retryEnabled(!special)
                .build();
        topologyProvisioner.ensureTopology(definition);
    }

    public List<ConsumerSubscription> getSubscriptions() {
        return List.copyOf(subscriptions);
    }

    @Override
    public void destroy() {
        for (ConsumerSubscription subscription : subscriptions) {
            subscription.stop();
        }
        subscriptions.clear();
    }
}
