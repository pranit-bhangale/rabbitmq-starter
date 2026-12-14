package rabbitmq.autoconfigure.configuration;

import io.micrometer.observation.ObservationRegistry;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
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
import rabbitmq.core.metadata.HeaderEnricher;
import rabbitmq.core.serialization.MessageConverterFactory;
import rabbitmq.core.topology.DestinationNameResolver;
import rabbitmq.core.topology.QueueCatalog;
import rabbitmq.core.topology.RabbitTopologyProvisioner;
import rabbitmq.producer.DefaultMessageFactory;
import rabbitmq.producer.DefaultMessageProducer;
import rabbitmq.producer.LoggingFailureHandler;
import rabbitmq.producer.MessageFactory;
import rabbitmq.producer.MessageProducer;
import rabbitmq.producer.ProducerFailureHandler;
import rabbitmq.producer.ProducerInterceptorChain;
import rabbitmq.producer.RabbitProducerInterceptor;

/**
 * Producer auto-configuration providing zero-YAML {@link RabbitTemplate} with publisher confirms,
 * Micrometer observation, Jackson 3 conversion, and {@link MessageProducer}.
 */
@AutoConfiguration(
        after = RabbitCoreAutoConfiguration.class,
        beforeName = "org.springframework.boot.rabbitmq.autoconfigure.RabbitAutoConfiguration"
)
@ConditionalOnClass(RabbitTemplate.class)
@ConditionalOnProperty(prefix = "rabbitmq.starter", name = "enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnProperty(prefix = "rabbitmq.starter.producer", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RabbitProducerAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(RabbitTemplate.class)
    public RabbitTemplate rabbitTemplate(
            ConnectionFactory connectionFactory,
            MessageConverter messageConverter,
            RabbitProperties properties,
            ObjectProvider<ObservationRegistry> observationRegistryProvider
    ) {
        RabbitTemplate template = new RabbitTemplate(connectionFactory);
        template.setMessageConverter(messageConverter);
        template.setMandatory(properties.getProducer().isMandatory());
        template.setObservationEnabled(properties.isObservationEnabled()
                && observationRegistryProvider.getIfAvailable() != null);
        return template;
    }

    @Bean
    @ConditionalOnMissingBean(MessageFactory.class)
    @SuppressWarnings("unchecked")
    public MessageFactory<Object> rabbitMessageFactory(
            DestinationNameResolver destinationNameResolver,
            QueueCatalog queueCatalog,
            HeaderEnricher<?> headerEnricher,
            MessageConverterFactory converterFactory,
            RabbitProperties properties
    ) {
        return new DefaultMessageFactory<>(
                destinationNameResolver,
                queueCatalog,
                (HeaderEnricher<Object>) headerEnricher,
                converterFactory,
                properties.getProducer().getSerialization(),
                properties.getProducer().getDefaultExchange()
        );
    }

    @Bean
    @ConditionalOnMissingBean(ProducerInterceptorChain.class)
    public ProducerInterceptorChain<Object> rabbitProducerInterceptorChain(
            ObjectProvider<RabbitProducerInterceptor<?>> interceptors
    ) {
        return new ProducerInterceptorChain<>(interceptors.orderedStream().toList());
    }

    @Bean
    @ConditionalOnMissingBean(ProducerFailureHandler.class)
    public ProducerFailureHandler<Object> rabbitProducerFailureHandler() {
        return new LoggingFailureHandler<>();
    }

    @Bean
    @ConditionalOnMissingBean(MessageProducer.class)
    public MessageProducer<Object> rabbitMessageProducer(
            RabbitTemplate rabbitTemplate,
            MessageFactory<Object> messageFactory,
            ProducerInterceptorChain<Object> interceptorChain,
            ProducerFailureHandler<Object> failureHandler,
            ObjectProvider<RabbitTopologyProvisioner> topologyProvisionerProvider,
            @Qualifier("rabbitVirtualThreadExecutor") AsyncTaskExecutor taskExecutor,
            RabbitProperties properties
    ) {
        return new DefaultMessageProducer<>(
                rabbitTemplate,
                messageFactory,
                interceptorChain,
                failureHandler,
                topologyProvisionerProvider.getIfAvailable(),
                taskExecutor,
                properties.getProducer().getSendTimeout()
        );
    }
}
