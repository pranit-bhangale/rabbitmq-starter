package rabbitmq.core.exception;

/**
 * Exception thrown when queue, exchange, or serialization configuration is invalid.
 */
public class QueueConfigurationException extends RabbitStarterException {

    public QueueConfigurationException(String message) {
        super(message);
    }

    public QueueConfigurationException(String message, Throwable cause) {
        super(message, cause);
    }
}
