package rabbitmq.consumer.interceptor;

import org.springframework.amqp.core.Message;
import org.springframework.core.Ordered;
import rabbitmq.core.model.MessageContext;

/**
 * Interceptor SPI invoked around RabbitMQ message consumption.
 *
 * @param <V> payload type
 */
public interface RabbitConsumerInterceptor<V> extends Ordered {

    default void beforeHandle(MessageContext<V> context) {
    }

    default void afterHandle(MessageContext<V> context) {
    }

    default void onError(Message message, Throwable error) {
    }

    @Override
    default int getOrder() {
        return 0;
    }
}
