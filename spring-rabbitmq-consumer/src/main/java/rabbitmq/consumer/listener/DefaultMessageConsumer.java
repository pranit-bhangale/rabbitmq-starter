package rabbitmq.consumer.listener;

import io.micrometer.observation.ObservationRegistry;
import org.aopalliance.intercept.MethodInterceptor;
import org.jspecify.annotations.Nullable;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.core.BatchMessageListener;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageListener;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.core.task.AsyncTaskExecutor;
import rabbitmq.consumer.interceptor.ConsumerInterceptorChain;
import rabbitmq.core.client.ConsumerSubscription;
import rabbitmq.core.exception.RabbitConsumeException;
import rabbitmq.core.model.BatchMessageContext;
import rabbitmq.core.model.MessageContext;
import rabbitmq.core.model.QueueDefinition;
import rabbitmq.core.model.SerializationFormat;
import rabbitmq.core.serialization.MessageConverterFactory;
import rabbitmq.core.topology.DestinationNameResolver;
import rabbitmq.core.topology.QueueCatalog;
import rabbitmq.core.topology.RabbitTopologyProvisioner;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Default {@link RabbitMessageConsumer} managing virtual-thread-enabled
 * {@link SimpleMessageListenerContainer} instances, async handler pipelines, and one-shot polling.
 */
public class DefaultMessageConsumer<V> implements RabbitMessageConsumer<V>, DisposableBean {

    private static final Duration DEFAULT_ASYNC_HANDLER_TIMEOUT = Duration.ofSeconds(60);

    private final ConnectionFactory connectionFactory;
    private final RabbitTemplate rabbitTemplate;
    private final QueueCatalog queueCatalog;
    private final DestinationNameResolver destinationNameResolver;
    private final MessageConverterFactory converterFactory;
    private final MethodInterceptor errorAdvice;
    private final ConsumerInterceptorChain<V> interceptorChain;
    private final @Nullable RabbitTopologyProvisioner topologyProvisioner;
    private final AsyncTaskExecutor listenerTaskExecutor;
    private final int defaultConcurrency;
    private final int defaultPrefetchCount;
    private final int defaultBatchSize;
    private final AcknowledgeMode defaultAckMode;
    private final SerializationFormat defaultSerialization;
    private final Duration asyncHandlerTimeout;
    private final boolean observationEnabled;
    private final @Nullable ObservationRegistry observationRegistry;
    private final AtomicInteger subscriptionCounter = new AtomicInteger();
    private final List<SimpleMessageListenerContainer> activeContainers = new CopyOnWriteArrayList<>();

    public DefaultMessageConsumer(
            ConnectionFactory connectionFactory,
            RabbitTemplate rabbitTemplate,
            QueueCatalog queueCatalog,
            DestinationNameResolver destinationNameResolver,
            MessageConverterFactory converterFactory,
            MethodInterceptor errorAdvice,
            ConsumerInterceptorChain<V> interceptorChain,
            @Nullable RabbitTopologyProvisioner topologyProvisioner,
            AsyncTaskExecutor listenerTaskExecutor,
            int defaultConcurrency,
            int defaultPrefetchCount,
            int defaultBatchSize,
            AcknowledgeMode defaultAckMode,
            SerializationFormat defaultSerialization,
            @Nullable Duration asyncHandlerTimeout,
            boolean observationEnabled,
            @Nullable ObservationRegistry observationRegistry
    ) {
        this.connectionFactory = connectionFactory;
        this.rabbitTemplate = rabbitTemplate;
        this.queueCatalog = queueCatalog;
        this.destinationNameResolver = destinationNameResolver;
        this.converterFactory = converterFactory;
        this.errorAdvice = errorAdvice;
        this.interceptorChain = interceptorChain;
        this.topologyProvisioner = topologyProvisioner;
        this.listenerTaskExecutor = listenerTaskExecutor;
        this.defaultConcurrency = Math.max(1, defaultConcurrency);
        this.defaultPrefetchCount = Math.max(1, defaultPrefetchCount);
        this.defaultBatchSize = Math.max(1, defaultBatchSize);
        this.defaultAckMode = defaultAckMode != null ? defaultAckMode : AcknowledgeMode.AUTO;
        this.defaultSerialization = defaultSerialization != null ? defaultSerialization : SerializationFormat.JSON;
        this.asyncHandlerTimeout = (asyncHandlerTimeout != null && !asyncHandlerTimeout.isNegative() && !asyncHandlerTimeout.isZero())
                ? asyncHandlerTimeout : DEFAULT_ASYNC_HANDLER_TIMEOUT;
        this.observationEnabled = observationEnabled;
        this.observationRegistry = observationRegistry;
    }

    @Override
    public ConsumerSubscription consume(
            String queue,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Consumer<MessageContext<V>> handler
    ) {
        String physicalQueue = resolveAndProvision(queue);
        MessageConverter converter = resolveConverter(physicalQueue, payloadType);
        SimpleMessageListenerContainer container = buildContainer(physicalQueue, concurrency, false);
        container.setMessageListener((MessageListener) message -> invokeSyncHandler(physicalQueue, message, converter, handler));
        return startContainer(physicalQueue, container);
    }

    @Override
    public ConsumerSubscription consumeAsync(
            String queue,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<MessageContext<V>, CompletableFuture<Void>> asyncHandler
    ) {
        String physicalQueue = resolveAndProvision(queue);
        MessageConverter converter = resolveConverter(physicalQueue, payloadType);
        SimpleMessageListenerContainer container = buildContainer(physicalQueue, concurrency, false);
        container.setMessageListener((MessageListener) message -> invokeAsyncHandler(physicalQueue, message, converter, asyncHandler));
        return startContainer(physicalQueue, container);
    }

    @Override
    public ConsumerSubscription consumeBatch(
            String queue,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Consumer<BatchMessageContext<V>> batchHandler
    ) {
        String physicalQueue = resolveAndProvision(queue);
        MessageConverter converter = resolveConverter(physicalQueue, payloadType);
        SimpleMessageListenerContainer container = buildContainer(physicalQueue, concurrency, true);
        container.setMessageListener((BatchMessageListener) messages -> {
            List<MessageContext<V>> contexts = messages.stream()
                    .map(msg -> MessageContextMapper.<V>toContext(physicalQueue, msg, converter))
                    .toList();
            contexts.forEach(interceptorChain::notifyBeforeHandle);
            try {
                batchHandler.accept(new BatchMessageContext<>(contexts));
                contexts.forEach(interceptorChain::notifyAfterHandle);
            } catch (RuntimeException ex) {
                messages.forEach(msg -> interceptorChain.notifyError(msg, ex));
                throw ex;
            }
        });
        return startContainer(physicalQueue, container);
    }

    @Override
    public ConsumerSubscription consumeBatchAsync(
            String queue,
            @Nullable Integer concurrency,
            @Nullable Class<V> payloadType,
            Function<BatchMessageContext<V>, CompletableFuture<Void>> asyncBatchHandler
    ) {
        return consumeBatch(queue, concurrency, payloadType, batch -> {
            try {
                CompletableFuture<Void> future = asyncBatchHandler.apply(batch);
                if (future != null) {
                    future.get(asyncHandlerTimeout.toMillis(), TimeUnit.MILLISECONDS);
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while executing async batch handler", ex);
            } catch (TimeoutException | ExecutionException ex) {
                Throwable cause = ex instanceof ExecutionException ? unwrap(ex) : ex;
                if (cause instanceof RuntimeException runtimeException) throw runtimeException;
                throw new IllegalStateException("Async batch handler failed", cause);
            }
        });
    }

    @Override
    public Optional<MessageContext<V>> pollOnce(
            String queue,
            @Nullable Class<V> payloadType,
            Duration timeout
    ) {
        String physicalQueue = resolveAndProvision(queue);
        Duration effectiveTimeout = timeout != null ? timeout : Duration.ofSeconds(5);
        Message received = rabbitTemplate.receive(physicalQueue, effectiveTimeout.toMillis());
        if (received == null) {
            return Optional.empty();
        }
        MessageConverter converter = resolveConverter(physicalQueue, payloadType);
        return Optional.of(MessageContextMapper.toContext(physicalQueue, received, converter));
    }

    @Override
    public CompletableFuture<Optional<MessageContext<V>>> pollOnceAsync(
            String queue,
            @Nullable Class<V> payloadType,
            Duration timeout
    ) {
        return CompletableFuture.supplyAsync(() -> pollOnce(queue, payloadType, timeout), listenerTaskExecutor);
    }

    private String resolveAndProvision(String queue) {
        String physicalQueue = destinationNameResolver.resolve(queue);
        if (topologyProvisioner != null) {
            topologyProvisioner.ensureQueue(physicalQueue);
        }
        return physicalQueue;
    }

    private MessageConverter resolveConverter(String physicalQueue, @Nullable Class<V> payloadType) {
        Optional<QueueDefinition> definition = queueCatalog.find(physicalQueue);
        SerializationFormat format = definition.map(QueueDefinition::serialization).orElse(defaultSerialization);
        Class<?> targetType = payloadType != null
                ? payloadType : definition.map(QueueDefinition::payloadType).orElse(null);
        return converterFactory.createConverter(format, targetType);
    }

    private SimpleMessageListenerContainer buildContainer(
            String physicalQueue,
            @Nullable Integer concurrency,
            boolean batchEnabled
    ) {
        SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(connectionFactory);
        container.setQueueNames(physicalQueue);
        int effectiveConcurrency = Math.max(1, concurrency != null ? concurrency : defaultConcurrency);
        container.setConcurrentConsumers(effectiveConcurrency);
        container.setMaxConcurrentConsumers(effectiveConcurrency);
        container.setPrefetchCount(defaultPrefetchCount);
        container.setAcknowledgeMode(defaultAckMode);
        container.setDefaultRequeueRejected(false);
        container.setTaskExecutor(listenerTaskExecutor);
        container.setAdviceChain(errorAdvice);
        container.setObservationEnabled(observationEnabled);
        if (batchEnabled) {
            container.setConsumerBatchEnabled(true);
            container.setBatchSize(defaultBatchSize);
            container.setDeBatchingEnabled(true);
        }
        return container;
    }

    private ConsumerSubscription startContainer(String physicalQueue, SimpleMessageListenerContainer container) {
        String subscriptionId = "rabbit-sub-" + subscriptionCounter.incrementAndGet() + "-" + physicalQueue;
        container.setBeanName(subscriptionId);
        container.setListenerId(subscriptionId);
        container.afterPropertiesSet();
        container.start();
        activeContainers.add(container);
        return new ContainerConsumerSubscription(subscriptionId, physicalQueue, container, activeContainers, listenerTaskExecutor);
    }

    private void invokeSyncHandler(
            String queue,
            Message message,
            MessageConverter converter,
            Consumer<MessageContext<V>> handler
    ) {
        MessageContext<V> context;
        try {
            context = MessageContextMapper.toContext(queue, message, converter);
        } catch (RuntimeException ex) {
            interceptorChain.notifyError(message, ex);
            throw ex;
        }
        interceptorChain.notifyBeforeHandle(context);
        try {
            handler.accept(context);
            interceptorChain.notifyAfterHandle(context);
        } catch (RuntimeException ex) {
            interceptorChain.notifyError(message, ex);
            throw ex;
        }
    }

    private void invokeAsyncHandler(
            String queue,
            Message message,
            MessageConverter converter,
            Function<MessageContext<V>, CompletableFuture<Void>> asyncHandler
    ) {
        MessageContext<V> context;
        try {
            context = MessageContextMapper.toContext(queue, message, converter);
        } catch (RuntimeException ex) {
            interceptorChain.notifyError(message, ex);
            throw ex;
        }
        interceptorChain.notifyBeforeHandle(context);
        try {
            CompletableFuture<Void> future = asyncHandler.apply(context);
            if (future != null) {
                future.get(asyncHandlerTimeout.toMillis(), TimeUnit.MILLISECONDS);
            }
            interceptorChain.notifyAfterHandle(context);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            RabbitConsumeException consumeEx = new RabbitConsumeException(
                    queue, message.getMessageProperties().getDeliveryTag(),
                    "Interrupted while executing async consumer handler", ex
            );
            interceptorChain.notifyError(message, consumeEx);
            throw consumeEx;
        } catch (TimeoutException | ExecutionException ex) {
            Throwable cause = unwrap(ex);
            RuntimeException toThrow = cause instanceof RuntimeException runtimeException
                    ? runtimeException
                    : new RabbitConsumeException(
                            queue, message.getMessageProperties().getDeliveryTag(),
                            "Async consumer handler failed", cause
                    );
            interceptorChain.notifyError(message, toThrow);
            throw toThrow;
        } catch (RuntimeException ex) {
            interceptorChain.notifyError(message, ex);
            throw ex;
        }
    }

    private Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    @Override
    public void destroy() {
        for (SimpleMessageListenerContainer container : activeContainers) {
            container.stop();
        }
        activeContainers.clear();
    }

    private record ContainerConsumerSubscription(
            String subscriptionId,
            String queue,
            SimpleMessageListenerContainer container,
            List<SimpleMessageListenerContainer> activeContainers,
            AsyncTaskExecutor executor
    ) implements ConsumerSubscription {

        @Override
        public boolean isRunning() {
            return container.isRunning();
        }

        @Override
        public void pause() {
            container.stop();
        }

        @Override
        public void resume() {
            container.start();
        }

        @Override
        public CompletableFuture<Void> stopAsync() {
            return CompletableFuture.runAsync(this::stop, executor);
        }

        @Override
        public void stop() {
            container.stop();
            activeContainers.remove(container);
        }
    }
}
