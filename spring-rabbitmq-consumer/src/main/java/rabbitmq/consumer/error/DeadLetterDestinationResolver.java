package rabbitmq.consumer.error;

import org.springframework.amqp.core.Message;

/**
 * Resolves the dead-letter exchange and routing key for a failed RabbitMQ {@link Message}.
 */
@FunctionalInterface
public interface DeadLetterDestinationResolver {

    DeadLetterDestination resolve(Message message, Throwable error);

    record DeadLetterDestination(
            String exchange,
            String routingKey,
            String queueName
    ) {
    }
}
