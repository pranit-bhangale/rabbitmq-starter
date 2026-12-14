package rabbitmq.producer;

import org.springframework.amqp.core.Message;
import org.springframework.core.Ordered;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.PublishResult;

/**
 * Interceptor SPI invoked before and after publishing a RabbitMQ message.
 *
 * @param <V> payload type
 */
public interface RabbitProducerInterceptor<V> extends Ordered {

    default MessageEnvelope<V> beforeSend(MessageEnvelope<V> envelope) {
        return envelope;
    }

    default void onSuccess(Message message, PublishResult<V> result) {
    }

    default void onFailure(Message message, Throwable error) {
    }

    @Override
    default int getOrder() {
        return 0;
    }
}
