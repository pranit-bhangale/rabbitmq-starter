package rabbitmq.producer;

import org.springframework.amqp.core.Message;
import rabbitmq.core.model.MessageEnvelope;

/**
 * Converts an outbound {@link MessageEnvelope} into a Spring AMQP {@link Message} and target destination.
 *
 * @param <V> payload type
 */
public interface MessageFactory<V> {

    PreparedMessage create(MessageEnvelope<V> envelope);

    record PreparedMessage(
            String exchange,
            String routingKey,
            String targetQueue,
            Message message,
            String correlationId,
            String messageId
    ) {
    }
}
