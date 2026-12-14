package rabbitmq.producer;

import org.jspecify.annotations.Nullable;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.support.converter.MessageConverter;
import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.metadata.HeaderEnricher;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.QueueDefinition;
import rabbitmq.core.model.SerializationFormat;
import rabbitmq.core.serialization.MessageConverterFactory;
import rabbitmq.core.topology.DestinationNameResolver;
import rabbitmq.core.topology.QueueCatalog;

import java.util.Date;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Default {@link MessageFactory} resolving destination names, enriching correlation/source headers,
 * and serializing payloads according to {@link QueueDefinition} or starter defaults.
 */
public class DefaultMessageFactory<V> implements MessageFactory<V> {

    private final DestinationNameResolver destinationNameResolver;
    private final QueueCatalog queueCatalog;
    private final HeaderEnricher<V> headerEnricher;
    private final MessageConverterFactory converterFactory;
    private final SerializationFormat defaultSerialization;
    private final String defaultExchange;

    public DefaultMessageFactory(
            DestinationNameResolver destinationNameResolver,
            QueueCatalog queueCatalog,
            HeaderEnricher<V> headerEnricher,
            MessageConverterFactory converterFactory,
            SerializationFormat defaultSerialization,
            @Nullable String defaultExchange
    ) {
        this.destinationNameResolver = destinationNameResolver;
        this.queueCatalog = queueCatalog;
        this.headerEnricher = headerEnricher;
        this.converterFactory = converterFactory;
        this.defaultSerialization = defaultSerialization != null ? defaultSerialization : SerializationFormat.JSON;
        this.defaultExchange = defaultExchange != null ? defaultExchange : "";
    }

    @Override
    public PreparedMessage create(MessageEnvelope<V> envelope) {
        String resolvedQueue = destinationNameResolver.resolve(envelope.routingKey());
        Optional<QueueDefinition> definition = queueCatalog.find(resolvedQueue);

        String exchange = envelope.exchange() != null
                ? envelope.exchange()
                : definition.map(QueueDefinition::exchange).filter(e -> !e.isBlank()).orElse(defaultExchange);
        String routingKey = envelope.exchange() != null
                ? envelope.routingKey()
                : definition.map(QueueDefinition::routingKey).filter(r -> !r.isBlank()).orElse(resolvedQueue);

        Map<String, String> enrichedHeaders = headerEnricher.enrich(envelope);
        String correlationId = enrichedHeaders.get(StarterHeaders.CORRELATION_ID);
        String messageId = (envelope.messageId() != null && !envelope.messageId().isBlank())
                ? envelope.messageId() : UUID.randomUUID().toString();

        MessageProperties properties = new MessageProperties();
        properties.setCorrelationId(correlationId);
        properties.setMessageId(messageId);
        properties.setTimestamp(Date.from(envelope.timestamp()));
        properties.setDeliveryMode(envelope.persistent() ? MessageDeliveryMode.PERSISTENT : MessageDeliveryMode.NON_PERSISTENT);
        if (envelope.expiration() != null && !envelope.expiration().isNegative() && !envelope.expiration().isZero()) {
            properties.setExpiration(String.valueOf(envelope.expiration().toMillis()));
        }
        if (envelope.priority() != null) {
            properties.setPriority(envelope.priority());
        }
        enrichedHeaders.forEach(properties::setHeader);

        SerializationFormat format = definition.map(QueueDefinition::serialization).orElse(defaultSerialization);
        MessageConverter converter = converterFactory.createConverter(format);
        Object payload = envelope.payload() != null ? envelope.payload() : new byte[0];
        Message message = converter.toMessage(payload, properties);
        return new PreparedMessage(exchange, routingKey, resolvedQueue, message, correlationId, messageId);
    }
}
