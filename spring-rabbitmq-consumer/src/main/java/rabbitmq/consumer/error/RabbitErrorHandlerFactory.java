package rabbitmq.consumer.error;

import org.aopalliance.intercept.MethodInterceptor;

/**
 * Factory producing the container {@link MethodInterceptor} advice handling retries and DLQ routing.
 */
@FunctionalInterface
public interface RabbitErrorHandlerFactory {

    MethodInterceptor create();
}
