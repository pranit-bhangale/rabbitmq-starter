package rabbitmq.autoconfigure.configuration;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.core.task.VirtualThreadTaskExecutor;
import rabbitmq.autoconfigure.client.DefaultRabbitClient;
import rabbitmq.autoconfigure.properties.RabbitProperties;
import rabbitmq.consumer.listener.RabbitMessageConsumer;
import rabbitmq.consumer.retry.DlqReprocessor;
import rabbitmq.core.client.RabbitClient;
import rabbitmq.core.metadata.CorrelationIdGenerator;
import rabbitmq.core.metadata.DefaultHeaderEnricher;
import rabbitmq.core.metadata.HeaderEnricher;
import rabbitmq.core.metadata.UuidCorrelationIdGenerator;
import rabbitmq.core.model.QueueDefinition;
import rabbitmq.core.model.RetryMode;
import rabbitmq.core.serialization.CustomMessageConverter;
import rabbitmq.core.serialization.DefaultMessageConverterFactory;
import rabbitmq.core.serialization.MessageConverterFactory;
import rabbitmq.core.topology.DefaultDestinationNameResolver;
import rabbitmq.core.topology.DefaultQueueCatalog;
import rabbitmq.core.topology.DestinationNameResolver;
import rabbitmq.core.topology.QueueCatalog;
import rabbitmq.core.topology.QueueCustomizer;
import rabbitmq.core.topology.RabbitTopologyProvisioner;
import rabbitmq.producer.MessageProducer;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.List;

/**
 * Core Spring Boot auto-configuration for the Spring RabbitMQ Starter library.
 * Enabled automatically when RabbitMQ is on the classpath unless {@code rabbitmq.starter.enabled=false}.
 */
@AutoConfiguration(beforeName = "org.springframework.boot.rabbitmq.autoconfigure.RabbitAutoConfiguration")
@ConditionalOnClass({RabbitTemplate.class, AmqpAdmin.class})
@ConditionalOnProperty(prefix = "rabbitmq.starter", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(RabbitProperties.class)
public class RabbitCoreAutoConfiguration {

    @Bean(name = "rabbitVirtualThreadExecutor")
    @ConditionalOnMissingBean(name = "rabbitVirtualThreadExecutor")
    public AsyncTaskExecutor rabbitVirtualThreadExecutor(RabbitProperties properties) {
        if (properties.isVirtualThreads()) {
            return new VirtualThreadTaskExecutor("rabbit-vt-");
        }
        return new SimpleAsyncTaskExecutor("rabbit-pt-");
    }

    @Bean
    @ConditionalOnMissingBean(ConnectionFactory.class)
    public CachingConnectionFactory rabbitConnectionFactory(
            RabbitProperties properties,
            Environment environment,
            ObjectProvider<SslBundles> sslBundlesProvider
    ) {
        com.rabbitmq.client.ConnectionFactory nativeCf = new com.rabbitmq.client.ConnectionFactory();
        nativeCf.setHost(RabbitPropertySupport.resolveHost(properties, environment));
        nativeCf.setPort(RabbitPropertySupport.resolvePort(properties, environment));
        nativeCf.setUsername(RabbitPropertySupport.resolveUsername(properties, environment));
        nativeCf.setPassword(RabbitPropertySupport.resolvePassword(properties, environment));
        nativeCf.setVirtualHost(RabbitPropertySupport.resolveVirtualHost(properties, environment));
        if (properties.getConnectionTimeout() != null && !properties.getConnectionTimeout().isNegative()) {
            nativeCf.setConnectionTimeout((int) properties.getConnectionTimeout().toMillis());
        }
        RabbitPropertySupport.applySsl(nativeCf, properties, environment, sslBundlesProvider.getIfAvailable());

        CachingConnectionFactory connectionFactory = new CachingConnectionFactory(nativeCf);
        String addresses = RabbitPropertySupport.resolveAddresses(properties, environment);
        if (RabbitPropertySupport.hasText(addresses)) {
            connectionFactory.setAddresses(addresses);
        }
        if (properties.getProducer().isPublisherConfirms()) {
            connectionFactory.setPublisherConfirmType(CachingConnectionFactory.ConfirmType.CORRELATED);
        }
        connectionFactory.setPublisherReturns(properties.getProducer().isPublisherReturns());
        return connectionFactory;
    }

    @Bean
    @ConditionalOnMissingBean(AmqpAdmin.class)
    @ConditionalOnProperty(prefix = "rabbitmq.starter.admin", name = "enabled", havingValue = "true", matchIfMissing = true)
    public RabbitAdmin rabbitAdmin(ConnectionFactory connectionFactory, RabbitProperties properties) {
        RabbitAdmin admin = new RabbitAdmin(connectionFactory);
        admin.setAutoStartup(properties.getAdmin().isAutoCreateQueues());
        return admin;
    }

    @Bean
    @ConditionalOnMissingBean
    public QueueCatalog queueCatalog(RabbitProperties properties, ObjectProvider<QueueDefinition> beanDefinitions) {
        DefaultQueueCatalog catalog = new DefaultQueueCatalog();
        properties.getQueues().forEach((logicalKey, qp) -> {
            String physicalName = RabbitPropertySupport.hasText(qp.getName()) ? qp.getName() : logicalKey;
            String routingKey = RabbitPropertySupport.hasText(qp.getRoutingKey()) ? qp.getRoutingKey() : physicalName;
            catalog.register(QueueDefinition.builder(physicalName)
                    .logicalName(logicalKey)
                    .exchange(qp.getExchange())
                    .exchangeType(qp.getExchangeType())
                    .routingKey(routingKey)
                    .durable(qp.isDurable())
                    .autoDelete(qp.isAutoDelete())
                    .queueType(qp.getQueueType())
                    .serialization(qp.getSerialization())
                    .payloadType(qp.getPayloadType())
                    .dlqEnabled(qp.isDlqEnabled())
                    .dlxName(qp.getDlxName())
                    .dlqName(qp.getDlqName())
                    .dlqRoutingKey(qp.getDlqRoutingKey())
                    .retryEnabled(qp.isRetryEnabled())
                    .retryQueueName(qp.getRetryQueueName())
                    .arguments(qp.getArguments())
                    .build());
        });
        beanDefinitions.orderedStream().forEach(catalog::register);
        return catalog;
    }

    @Bean
    @ConditionalOnMissingBean
    public DestinationNameResolver destinationNameResolver(QueueCatalog queueCatalog) {
        return new DefaultDestinationNameResolver(queueCatalog);
    }

    @Bean
    @ConditionalOnMissingBean
    public CorrelationIdGenerator correlationIdGenerator() {
        return new UuidCorrelationIdGenerator();
    }

    @Bean
    @ConditionalOnMissingBean(HeaderEnricher.class)
    public HeaderEnricher<?> headerEnricher(
            RabbitProperties properties,
            Environment environment,
            CorrelationIdGenerator correlationIdGenerator
    ) {
        String sourceService = RabbitPropertySupport.resolveClientId(properties, environment);
        return new DefaultHeaderEnricher<>(sourceService, correlationIdGenerator);
    }

    @Bean
    @ConditionalOnMissingBean
    public MessageConverterFactory rabbitMessageConverterFactory(
            RabbitProperties properties,
            ObjectProvider<JsonMapper> jsonMapperProvider,
            ObjectProvider<CustomMessageConverter> customConverterProvider
    ) {
        return new DefaultMessageConverterFactory(
                jsonMapperProvider.getIfAvailable(),
                properties.getConsumer().getTrustedPackages(),
                properties.getProducer().isAddTypeHeaders(),
                customConverterProvider.getIfAvailable()
        );
    }

    @Bean
    @ConditionalOnMissingBean(MessageConverter.class)
    public MessageConverter rabbitMessageConverter(
            MessageConverterFactory converterFactory,
            RabbitProperties properties
    ) {
        return converterFactory.createConverter(properties.getProducer().getSerialization());
    }

    @Bean
    @ConditionalOnMissingBean
    public RabbitTopologyProvisioner rabbitTopologyProvisioner(
            ObjectProvider<AmqpAdmin> amqpAdminProvider,
            QueueCatalog queueCatalog,
            DestinationNameResolver destinationNameResolver,
            ObjectProvider<QueueCustomizer> customizers,
            RabbitProperties properties
    ) {
        RabbitProperties.AdminProperties admin = properties.getAdmin();
        RabbitProperties.ConsumerProperties consumer = properties.getConsumer();
        boolean retryQueueEnabled = consumer.getRetry().isEnabled()
                && consumer.getRetry().getMode() == RetryMode.NON_BLOCKING;
        return new RabbitTopologyProvisioner(
                amqpAdminProvider.getIfAvailable(),
                queueCatalog,
                destinationNameResolver,
                customizers.orderedStream().toList(),
                admin.isEnabled() && admin.isAutoCreateQueues(),
                consumer.getDlq().isEnabled(),
                consumer.getDlq().getExchangeName(),
                consumer.getDlq().getSuffix(),
                retryQueueEnabled,
                consumer.getRetry().getExchangeName(),
                consumer.getRetry().getSuffix(),
                admin.getDefaultQueueType(),
                admin.getDefaultQueueArguments()
        );
    }

    @Bean
    @ConditionalOnMissingBean(name = "starterRabbitDeclarables")
    @ConditionalOnProperty(prefix = "rabbitmq.starter.admin", name = "enabled", havingValue = "true", matchIfMissing = true)
    public Declarables starterRabbitDeclarables(
            QueueCatalog queueCatalog,
            RabbitTopologyProvisioner topologyProvisioner
    ) {
        List<Declarable> all = new ArrayList<>();
        for (QueueDefinition definition : queueCatalog.getAll()) {
            all.addAll(topologyProvisioner.buildDeclarables(definition).getDeclarables());
        }
        return new Declarables(all);
    }

    @Bean
    @ConditionalOnMissingBean(RabbitClient.class)
    public RabbitClient rabbitClient(
            ObjectProvider<MessageProducer<Object>> producerProvider,
            ObjectProvider<RabbitMessageConsumer<Object>> consumerProvider,
            ObjectProvider<DlqReprocessor> dlqReprocessorProvider
    ) {
        return new DefaultRabbitClient(producerProvider, consumerProvider, dlqReprocessorProvider);
    }
}
