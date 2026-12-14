package rabbitmq.producer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import rabbitmq.core.model.MessageEnvelope;

/**
 * Default {@link ProducerFailureHandler} logging publish failures with destination and correlation ID.
 */
public class LoggingFailureHandler<V> implements ProducerFailureHandler<V> {

    private static final Logger log = LoggerFactory.getLogger(LoggingFailureHandler.class);

    @Override
    public void handleFailure(MessageEnvelope<V> envelope, Message message, Throwable error) {
        log.error(
                "Failed to publish RabbitMQ message to exchange ['{}'] routingKey ['{}'] correlationId ['{}']: {}",
                envelope.exchange(), envelope.routingKey(), message.getMessageProperties().getCorrelationId(),
                error.getMessage(), error
        );
    }
}
