package rabbitmq.producer;

import org.springframework.amqp.core.Message;
import rabbitmq.core.model.MessageEnvelope;

/**
 * Hook invoked when a RabbitMQ publish attempt fails or is NACKed/returned.
 *
 * @param <V> payload type
 */
@FunctionalInterface
public interface ProducerFailureHandler<V> {

    void handleFailure(MessageEnvelope<V> envelope, Message message, Throwable error);
}
