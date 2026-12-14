package rabbitmq.core.topology;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.ExchangeBuilder;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import rabbitmq.core.model.ExchangeType;
import rabbitmq.core.model.QueueDefinition;
import rabbitmq.core.model.QueueType;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Idempotent on-demand and startup RabbitMQ topology provisioner declaring main queues,
 * exchanges, bindings, dead-letter exchanges/queues (DLX/DLQ), and non-blocking retry queues.
 */
public class RabbitTopologyProvisioner {

    private static final Logger log = LoggerFactory.getLogger(RabbitTopologyProvisioner.class);

    private final @Nullable AmqpAdmin amqpAdmin;
    private final QueueCatalog queueCatalog;
    private final DestinationNameResolver destinationNameResolver;
    private final List<QueueCustomizer> customizers;
    private final boolean autoCreateQueues;
    private final boolean defaultDlqEnabled;
    private final String defaultDlxName;
    private final String dlqSuffix;
    private final boolean defaultRetryQueueEnabled;
    private final String defaultRetryExchangeName;
    private final String retrySuffix;
    private final QueueType defaultQueueType;
    private final Map<String, Object> defaultQueueArguments;
    private final Set<String> ensuredQueues = ConcurrentHashMap.newKeySet();

    public RabbitTopologyProvisioner(
            @Nullable AmqpAdmin amqpAdmin,
            QueueCatalog queueCatalog,
            DestinationNameResolver destinationNameResolver,
            List<QueueCustomizer> customizers,
            boolean autoCreateQueues,
            boolean defaultDlqEnabled,
            String defaultDlxName,
            String dlqSuffix,
            boolean defaultRetryQueueEnabled,
            String defaultRetryExchangeName,
            String retrySuffix,
            QueueType defaultQueueType,
            @Nullable Map<String, Object> defaultQueueArguments
    ) {
        this.amqpAdmin = amqpAdmin;
        this.queueCatalog = queueCatalog;
        this.destinationNameResolver = destinationNameResolver;
        this.customizers = customizers == null ? List.of() : List.copyOf(customizers);
        this.autoCreateQueues = autoCreateQueues;
        this.defaultDlqEnabled = defaultDlqEnabled;
        this.defaultDlxName = hasText(defaultDlxName) ? defaultDlxName : "rabbitmq.starter.dlx";
        this.dlqSuffix = hasText(dlqSuffix) ? dlqSuffix : ".dlq";
        this.defaultRetryQueueEnabled = defaultRetryQueueEnabled;
        this.defaultRetryExchangeName = hasText(defaultRetryExchangeName) ? defaultRetryExchangeName : "rabbitmq.starter.retry";
        this.retrySuffix = hasText(retrySuffix) ? retrySuffix : ".retry";
        this.defaultQueueType = defaultQueueType != null ? defaultQueueType : QueueType.CLASSIC;
        this.defaultQueueArguments = defaultQueueArguments == null ? Map.of() : Map.copyOf(defaultQueueArguments);
    }

    public void ensureQueue(String queueName) {
        String resolved = destinationNameResolver.resolve(queueName);
        QueueDefinition existing = queueCatalog.find(resolved).orElse(null);
        if (existing != null) {
            ensureTopology(existing);
            return;
        }
        boolean isDlqOrRetry = isDeadLetterOrRetryQueue(resolved);
        QueueDefinition definition = QueueDefinition.builder(resolved)
                .queueType(defaultQueueType)
                .dlqEnabled(defaultDlqEnabled && !isDlqOrRetry)
                .retryEnabled(defaultRetryQueueEnabled && !isDlqOrRetry)
                .arguments(defaultQueueArguments)
                .build();
        ensureTopology(definition);
    }

    public void ensureTopology(QueueDefinition definition) {
        queueCatalog.register(definition);
        if (!autoCreateQueues || amqpAdmin == null || !ensuredQueues.add(definition.name())) {
            return;
        }
        try {
            Declarables declarables = buildDeclarables(definition);
            for (Declarable declarable : declarables.getDeclarables()) {
                if (declarable instanceof Exchange exchange) {
                    amqpAdmin.declareExchange(exchange);
                } else if (declarable instanceof Queue queue) {
                    amqpAdmin.declareQueue(queue);
                } else if (declarable instanceof Binding binding) {
                    amqpAdmin.declareBinding(binding);
                }
            }
            log.debug("Auto-provisioned RabbitMQ topology for queue ['{}']", definition.name());
        } catch (RuntimeException ex) {
            ensuredQueues.remove(definition.name());
            log.warn("Could not auto-provision RabbitMQ topology for queue ['{}']: {}", definition.name(), ex.getMessage());
        }
    }

    public Declarables buildDeclarables(QueueDefinition definition) {
        List<Declarable> items = new ArrayList<>();
        boolean isSpecialQueue = isDeadLetterOrRetryQueue(definition.name());
        boolean createDlq = definition.dlqEnabled() && defaultDlqEnabled && !isSpecialQueue;
        boolean createRetry = definition.retryEnabled() && defaultRetryQueueEnabled && !isSpecialQueue;

        String dlxName = hasText(definition.dlxName()) ? definition.dlxName() : defaultDlxName;
        String dlqName = hasText(definition.dlqName())
                ? definition.dlqName() : destinationNameResolver.resolveDlq(definition.name(), dlqSuffix);
        String dlqRoutingKey = hasText(definition.dlqRoutingKey()) ? definition.dlqRoutingKey() : dlqName;

        if (createDlq) {
            DirectExchange dlx = ExchangeBuilder.directExchange(dlxName).durable(true).build();
            Queue dlq = buildQueueBuilder(dlqName, definition.durable(), definition.autoDelete(), definition.queueType()).build();
            Binding dlqBinding = BindingBuilder.bind(dlq).to(dlx).with(dlqRoutingKey);
            items.add(dlx);
            items.add(dlq);
            items.add(dlqBinding);
        }

        QueueBuilder mainBuilder = buildQueueBuilder(
                definition.name(), definition.durable(), definition.autoDelete(), definition.queueType()
        );
        Map<String, Object> mergedArgs = new LinkedHashMap<>(defaultQueueArguments);
        mergedArgs.putAll(definition.arguments());
        if (!mergedArgs.isEmpty()) {
            mainBuilder.withArguments(mergedArgs);
        }
        if (createDlq) {
            mainBuilder.deadLetterExchange(dlxName);
            mainBuilder.deadLetterRoutingKey(dlqRoutingKey);
        }
        for (QueueCustomizer customizer : customizers) {
            customizer.customize(definition, mainBuilder);
        }
        Queue mainQueue = mainBuilder.build();
        items.add(mainQueue);

        if (hasText(definition.exchange()) && definition.exchangeType() != ExchangeType.DEFAULT) {
            Exchange mainExchange = buildExchange(definition.exchange(), definition.exchangeType());
            items.add(mainExchange);
            items.add(bindQueueToExchange(mainQueue, mainExchange, definition.routingKey()));
        }

        if (createRetry) {
            String retryQueueName = hasText(definition.retryQueueName())
                    ? definition.retryQueueName()
                    : destinationNameResolver.resolveRetry(definition.name(), retrySuffix);
            DirectExchange retryExchange = ExchangeBuilder.directExchange(defaultRetryExchangeName).durable(true).build();
            Queue retryQueue = buildQueueBuilder(retryQueueName, true, false, definition.queueType())
                    .deadLetterExchange("")
                    .deadLetterRoutingKey(definition.name())
                    .build();
            Binding retryBinding = BindingBuilder.bind(retryQueue).to(retryExchange).with(retryQueueName);
            items.add(retryExchange);
            items.add(retryQueue);
            items.add(retryBinding);
        }

        return new Declarables(items);
    }

    public boolean isDeadLetterOrRetryQueue(String queueName) {
        return queueName.endsWith(dlqSuffix) || queueName.endsWith(retrySuffix);
    }

    public String getDefaultDlxName() {
        return defaultDlxName;
    }

    public String getDlqSuffix() {
        return dlqSuffix;
    }

    public String getDefaultRetryExchangeName() {
        return defaultRetryExchangeName;
    }

    public String getRetrySuffix() {
        return retrySuffix;
    }

    private QueueBuilder buildQueueBuilder(String name, boolean durable, boolean autoDelete, QueueType queueType) {
        QueueBuilder builder = durable ? QueueBuilder.durable(name) : QueueBuilder.nonDurable(name);
        if (autoDelete) builder.autoDelete();
        if (queueType == QueueType.QUORUM) {
            builder.quorum();
        }
        return builder;
    }

    private Exchange buildExchange(String name, ExchangeType type) {
        return switch (type) {
            case TOPIC -> ExchangeBuilder.topicExchange(name).durable(true).build();
            case FANOUT -> ExchangeBuilder.fanoutExchange(name).durable(true).build();
            case DIRECT, DEFAULT -> ExchangeBuilder.directExchange(name).durable(true).build();
        };
    }

    private Binding bindQueueToExchange(Queue queue, Exchange exchange, String routingKey) {
        if (exchange instanceof FanoutExchange fanoutExchange) {
            return BindingBuilder.bind(queue).to(fanoutExchange);
        }
        if (exchange instanceof TopicExchange topicExchange) {
            return BindingBuilder.bind(queue).to(topicExchange).with(routingKey);
        }
        if (exchange instanceof DirectExchange directExchange) {
            return BindingBuilder.bind(queue).to(directExchange).with(routingKey);
        }
        return BindingBuilder.bind(queue).to(exchange).with(routingKey).noargs();
    }

    private static boolean hasText(@Nullable String value) {
        return value != null && !value.isBlank();
    }
}
