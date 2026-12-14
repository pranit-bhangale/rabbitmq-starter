package rabbitmq.consumer.error;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;

/**
 * Default {@link RabbitFailureListener} logging retry attempts, scheduled delays, and DLQ recoveries.
 */
public class LoggingRabbitFailureListener implements RabbitFailureListener {

    private static final Logger log = LoggerFactory.getLogger(LoggingRabbitFailureListener.class);

    @Override
    public void onFailure(Message message, Throwable error, int deliveryAttempt) {
        log.warn(
                "RabbitMQ consumer failure on queue ['{}'] attempt [{}] correlationId ['{}']: {}",
                message.getMessageProperties().getConsumerQueue(),
                deliveryAttempt,
                message.getMessageProperties().getCorrelationId(),
                error.getMessage()
        );
    }

    @Override
    public void onRetryScheduled(Message message, Throwable error, int retryAttempt, long delayMillis) {
        log.warn(
                "Scheduled non-blocking RabbitMQ retry [{}] in {}ms for queue ['{}'] correlationId ['{}']: {}",
                retryAttempt,
                delayMillis,
                message.getMessageProperties().getConsumerQueue(),
                message.getMessageProperties().getCorrelationId(),
                error.getMessage()
        );
    }

    @Override
    public void onRecovered(Message message, Throwable error) {
        log.error(
                "Routed RabbitMQ message from queue ['{}'] correlationId ['{}'] to DLQ due to: {}",
                message.getMessageProperties().getConsumerQueue(),
                message.getMessageProperties().getCorrelationId(),
                error.getMessage(),
                error
        );
    }
}
