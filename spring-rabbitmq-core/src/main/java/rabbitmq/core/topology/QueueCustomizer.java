package rabbitmq.core.topology;

import org.springframework.amqp.core.QueueBuilder;
import rabbitmq.core.model.QueueDefinition;

/**
 * Customizer hook invoked before building an AMQP {@link org.springframework.amqp.core.Queue}.
 */
@FunctionalInterface
public interface QueueCustomizer {

    void customize(QueueDefinition definition, QueueBuilder builder);
}
