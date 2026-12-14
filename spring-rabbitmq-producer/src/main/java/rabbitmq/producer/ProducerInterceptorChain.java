package rabbitmq.producer;

import org.springframework.amqp.core.Message;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.PublishResult;

import java.util.List;

/**
 * Ordered execution chain of {@link RabbitProducerInterceptor} hooks.
 */
public class ProducerInterceptorChain<V> {

    private final List<RabbitProducerInterceptor<V>> interceptors;

    @SuppressWarnings("unchecked")
    public ProducerInterceptorChain(List<? extends RabbitProducerInterceptor<?>> interceptors) {
        this.interceptors = interceptors == null
                ? List.of()
                : interceptors.stream().map(i -> (RabbitProducerInterceptor<V>) i).toList();
    }

    public MessageEnvelope<V> applyBeforeSend(MessageEnvelope<V> envelope) {
        MessageEnvelope<V> current = envelope;
        for (RabbitProducerInterceptor<V> interceptor : interceptors) {
            current = interceptor.beforeSend(current);
        }
        return current;
    }

    public void notifySuccess(Message message, PublishResult<V> result) {
        for (RabbitProducerInterceptor<V> interceptor : interceptors) {
            interceptor.onSuccess(message, result);
        }
    }

    public void notifyFailure(Message message, Throwable error) {
        for (RabbitProducerInterceptor<V> interceptor : interceptors) {
            interceptor.onFailure(message, error);
        }
    }
}
