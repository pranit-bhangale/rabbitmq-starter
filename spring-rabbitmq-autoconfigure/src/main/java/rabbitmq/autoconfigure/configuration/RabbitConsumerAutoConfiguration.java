package rabbitmq.autoconfigure.configuration;

import io.micrometer.observation.ObservationRegistry;
import org.aopalliance.intercept.MethodInterceptor;
import org.springframework.amqp.rabbit.annotation.EnableRabbit;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.core.task.AsyncTaskExecutor;
import rabbitmq.autoconfigure.properties.RabbitProperties;
import rabbitmq.consumer.error.BackOffFactory;
import rabbitmq.consumer.error.DeadLetterDestinationResolver;
import rabbitmq.consumer.error.DefaultBackOffFactory;
import rabbitmq.consumer.error.DefaultDeadLetterDestinationResolver;
import rabbitmq.consumer.error.DefaultExceptionClassifier;
import rabbitmq.consumer.error.DefaultRabbitErrorHandlerFactory;
import rabbitmq.consumer.error.ExceptionClassifier;
import rabbitmq.consumer.error.LoggingRabbitFailureListener;
import rabbitmq.consumer.error.RabbitDeadLetterRecoverer;
import rabbitmq.consumer.error.RabbitErrorHandlerFactory;
import rabbitmq.consumer.error.RabbitFailureListener;
import rabbitmq.consumer.handler.AsyncQueueMessageHandler;
import rabbitmq.consumer.handler.QueueBatchMessageHandler;
import rabbitmq.consumer.handler.QueueMessageHandler;
import rabbitmq.consumer.interceptor.ConsumerInterceptorChain;
import rabbitmq.consumer.interceptor.RabbitConsumerInterceptor;
import rabbitmq.consumer.listener.DefaultMessageConsumer;
import rabbitmq.consumer.listener.QueueHandlerRegistrar;
import rabbitmq.consumer.listener.RabbitMessageConsumer;
import rabbitmq.consumer.retry.DlqReprocessor;
import rabbitmq.core.serialization.MessageConverterFactory;
import rabbitmq.core.topology.DestinationNameResolver;
import rabbitmq.core.topology.QueueCatalog;
import rabbitmq.core.topology.RabbitTopologyProvisioner;

/**
 * Consumer, virtual-thread listener, blocking/non-blocking retry, DLQ routing,
 * and Micrometer observation auto-configuration.
 */
@EnableRabbit
@AutoConfiguration(
        after = {RabbitCoreAutoConfiguration.class, RabbitProducerAutoConfiguration.class},
        beforeName = "org.springframework.boot.rabbitmq.autoconfigure.RabbitAutoConfiguration"
)
@ConditionalOnClass({EnableRabbit.class, SimpleRabbitListenerContainerFactory.class})
@ConditionalOnProperty(prefix = "rabbitmq.starter", name = "enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnProperty(prefix = "rabbitmq.starter.consumer", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitConsumerAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(RabbitTemplate.class)
    public RabbitTemplate consumerFallbackRabbitTemplate(
            ConnectionFactory connectionFactory,
            MessageConverter messageConverter
    ) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter);
        return template;
    }

    @Bean
    @ConditionalOnMissingBean
    public ExceptionClassifier rabbitExceptionClassifier(RabbitProperties properties) {
        return new DefaultExceptionClassifier(properties.getConsumer().getRetry().getNonRetryableExceptions());
    }

    @Bean
    @ConditionalOnMissingBean
    public BackOffFactory rabbitBackOffFactory(RabbitProperties properties) {
        RabbitProperties.RetryProperties retry = properties.getConsumer().getRetry();
        RabbitProperties.BackoffProperties backoff = retry.getBackoff();
        return new DefaultBackOffFactory(
                backoff.getStrategy(),
                retry.getMaxAttempts(),
                backoff.getInitialInterval(),
                backoff.getMultiplier(),
                backoff.getMaxInterval(),
                backoff.getJitter()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public DeadLetterDestinationResolver deadLetterDestinationResolver(
            QueueCatalog queueCatalog,
            DestinationNameResolver destinationNameResolver,
            RabbitProperties properties
    ) {
        return new DefaultDeadLetterDestinationResolver(
                queueCatalog,
                destinationNameResolver,
                properties.getConsumer().getDlq().getExchangeName(),
                properties.getConsumer().getDlq().getSuffix()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public RabbitFailureListener rabbitFailureListener() {
        return new LoggingRabbitFailureListener();
    }

    @Bean
    @ConditionalOnMissingBean(MessageRecoverer.class)
    public MessageRecoverer rabbitDeadLetterRecoverer(
            RabbitTemplate rabbitTemplate,
            DeadLetterDestinationResolver destinationResolver,
            ObjectProvider<RabbitTopologyProvisioner> topologyProvisionerProvider,
            RabbitProperties properties,
            ObjectProvider<RabbitFailureListener> failureListeners
    ) {
        RabbitProperties.DlqProperties dlq = properties.getConsumer().getDlq();
        return new RabbitDeadLetterRecoverer(
                rabbitTemplate,
                destinationResolver,
                topologyProvisionerProvider.getIfAvailable(),
                dlq.isIncludeExceptionHeaders(),
                dlq.getSuffix(),
                failureListeners.orderedStream().toList()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public RabbitErrorHandlerFactory rabbitErrorHandlerFactory(
            RabbitProperties properties,
            BackOffFactory backOffFactory,
            ExceptionClassifier exceptionClassifier,
            ObjectProvider<MessageRecoverer> recovererProvider,
            RabbitTemplate rabbitTemplate,
            DestinationNameResolver destinationNameResolver,
            ObjectProvider<RabbitTopologyProvisioner> topologyProvisionerProvider,
            ObjectProvider<RabbitFailureListener> failureListeners
    ) {
        RabbitProperties.ConsumerProperties consumer = properties.getConsumer();
        RabbitProperties.RetryProperties retry = consumer.getRetry();
        MessageRecoverer recoverer = consumer.getDlq().isEnabled()
                ? recovererProvider.getIfAvailable() : null;
        return new DefaultRabbitErrorHandlerFactory(
                retry.getMode(),
                retry.isEnabled(),
                retry.getMaxAttempts(),
                backOffFactory,
                exceptionClassifier,
                recoverer,
                rabbitTemplate,
                destinationNameResolver,
                topologyProvisionerProvider.getIfAvailable(),
                retry.getExchangeName(),
                retry.getSuffix(),
                consumer.getDlq().getSuffix(),
                failureListeners.orderedStream().toList()
        );
    }

    @Bean(name = "rabbitErrorAdvice")
    @ConditionalOnMissingBean(name = "rabbitErrorAdvice")
    public MethodInterceptor rabbitErrorAdvice(RabbitErrorHandlerFactory errorHandlerFactory) {
        return errorHandlerFactory.create();
    }

    @Bean
    @ConditionalOnMissingBean
    public DlqReprocessor dlqReprocessor(
            RabbitTemplate rabbitTemplate,
            DestinationNameResolver destinationNameResolver,
            RabbitProperties properties
    ) {
        return new DlqReprocessor(
                rabbitTemplate,
                destinationNameResolver,
                properties.getConsumer().getDlq().getSuffix()
        );
    }

    @Bean(name = "rabbitConsumerInterceptorChain")
    @ConditionalOnMissingBean(ConsumerInterceptorChain.class)
    public ConsumerInterceptorChain<Object> rabbitConsumerInterceptorChain(
            ObjectProvider<RabbitConsumerInterceptor<?>> interceptors
    ) {
        return new ConsumerInterceptorChain<>(interceptors.orderedStream().toList());
    }

    @Bean(name = "rabbitListenerContainerFactory")
    @ConditionalOnMissingBean(name = "rabbitListenerContainerFactory")
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory,
            MessageConverterFactory converterFactory,
            @Qualifier("rabbitErrorAdvice") MethodInterceptor errorAdvice,
            @Qualifier("rabbitVirtualThreadExecutor") AsyncTaskExecutor listenerTaskExecutor,
            RabbitProperties properties,
            ObjectProvider<ObservationRegistry> observationRegistryProvider
    ) {
        RabbitProperties.ConsumerProperties consumer = properties.getConsumer();
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(converterFactory.createConverter(consumer.getDeserialization()));
        int concurrency = Math.max(1, consumer.getConcurrency());
        factory.setConcurrentConsumers(concurrency);
        factory.setMaxConcurrentConsumers(concurrency);
        factory.setPrefetchCount(Math.max(1, consumer.getPrefetchCount()));
        factory.setAcknowledgeMode(consumer.getAcknowledgeMode());
        factory.setDefaultRequeueRejected(false);
        factory.setTaskExecutor(listenerTaskExecutor);
        factory.setAdviceChain(errorAdvice);
        factory.setObservationEnabled(properties.isObservationEnabled()
                && observationRegistryProvider.getIfAvailable() != null);
        return factory;
    }

    @Bean
    @ConditionalOnMissingBean(RabbitMessageConsumer.class)
    public RabbitMessageConsumer<Object> rabbitMessageConsumer(
            ConnectionFactory connectionFactory,
            RabbitTemplate rabbitTemplate,
            QueueCatalog queueCatalog,
            DestinationNameResolver destinationNameResolver,
            MessageConverterFactory converterFactory,
            @Qualifier("rabbitErrorAdvice") MethodInterceptor errorAdvice,
            ConsumerInterceptorChain<Object> interceptorChain,
            ObjectProvider<RabbitTopologyProvisioner> topologyProvisionerProvider,
            @Qualifier("rabbitVirtualThreadExecutor") AsyncTaskExecutor listenerTaskExecutor,
            RabbitProperties properties,
            ObjectProvider<ObservationRegistry> observationRegistryProvider
    ) {
        RabbitProperties.ConsumerProperties consumer = properties.getConsumer();
        return new DefaultMessageConsumer<>(
                connectionFactory,
                rabbitTemplate,
                queueCatalog,
                destinationNameResolver,
                converterFactory,
                errorAdvice,
                interceptorChain,
                topologyProvisionerProvider.getIfAvailable(),
                listenerTaskExecutor,
                consumer.getConcurrency(),
                consumer.getPrefetchCount(),
                consumer.getBatchSize(),
                consumer.getAcknowledgeMode(),
                consumer.getDeserialization(),
                consumer.getAsyncHandlerTimeout(),
                properties.isObservationEnabled() && observationRegistryProvider.getIfAvailable() != null,
                observationRegistryProvider.getIfAvailable()
        );
    }

    @Bean
    @ConditionalOnMissingBean(QueueHandlerRegistrar.class)
    public QueueHandlerRegistrar<Object> queueHandlerRegistrar(
            RabbitMessageConsumer<Object> messageConsumer,
            DestinationNameResolver destinationNameResolver,
            ObjectProvider<RabbitTopologyProvisioner> topologyProvisionerProvider,
            ObjectProvider<QueueMessageHandler<?>> handlers,
            ObjectProvider<AsyncQueueMessageHandler<?>> asyncHandlers,
            ObjectProvider<QueueBatchMessageHandler<?>> batchHandlers
    ) {
        return new QueueHandlerRegistrar<>(
                messageConsumer,
                destinationNameResolver,
                topologyProvisionerProvider.getIfAvailable(),
                handlers.orderedStream().toList(),
                asyncHandlers.orderedStream().toList(),
                batchHandlers.orderedStream().toList()
        );
    }
}
