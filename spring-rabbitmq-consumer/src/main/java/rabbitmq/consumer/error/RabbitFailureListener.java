package rabbitmq.consumer.error;

import org.springframework.amqp.core.Message;

/**
 * Listener notified on consumer failures, scheduled retries, and dead-letter recovery.
 */
public interface RabbitFailureListener {

    default void onFailure(Message message, Throwable error, int deliveryAttempt) {
    }

    default void onRetryScheduled(Message message, Throwable error, int retryAttempt, long delayMillis) {
    }

    default void onRecovered(Message message, Throwable error) {
    }
}
