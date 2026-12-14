package rabbitmq.consumer.interceptor;

import org.springframework.amqp.core.Message;
import rabbitmq.core.model.MessageContext;

import java.util.List;

/**
 * Ordered execution chain of {@link RabbitConsumerInterceptor} hooks.
 */
public class ConsumerInterceptorChain<V> {

    private final List<RabbitConsumerInterceptor<V>> interceptors;

    @SuppressWarnings("unchecked")
    public ConsumerInterceptorChain(List<? extends RabbitConsumerInterceptor<?>> interceptors) {
        this.interceptors = interceptors == null
                ? List.of()
                : interceptors.stream().map(i -> (RabbitConsumerInterceptor<V>) i).toList();
    }

    public void notifyBeforeHandle(MessageContext<V> context) {
        for (RabbitConsumerInterceptor<V> interceptor : interceptors) {
            interceptor.beforeHandle(context);
        }
    }

    public void notifyAfterHandle(MessageContext<V> context) {
        for (RabbitConsumerInterceptor<V> interceptor : interceptors) {
            interceptor.afterHandle(context);
        }
    }

    public void notifyError(Message message, Throwable error) {
        for (RabbitConsumerInterceptor<V> interceptor : interceptors) {
            interceptor.onError(message, error);
        }
    }
}
