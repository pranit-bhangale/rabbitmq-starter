package rabbitmq.core.metadata;

import rabbitmq.core.model.MessageEnvelope;

import java.util.Map;

/**
 * Enriches outbound RabbitMQ messages with correlation ID, source service, and publish timestamp headers.
 *
 * @param <V> payload type
 */
@FunctionalInterface
public interface HeaderEnricher<V> {

    Map<String, String> enrich(MessageEnvelope<V> envelope);
}
