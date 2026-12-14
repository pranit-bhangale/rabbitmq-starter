package rabbitmq.core.exception;

/**
 * Base runtime exception for all Spring RabbitMQ Starter failures.
 */
public class RabbitStarterException extends RuntimeException {

    public RabbitStarterException(String message) {
        super(message);
    }

    public RabbitStarterException(String message, Throwable cause) {
        super(message, cause);
    }
}
