package rabbitmq.core.exception;

/**
 * Marker exception indicating a consumer failure must skip retries and route directly to the DLQ.
 */
public class NonRetryableRabbitException extends RabbitStarterException {

    public NonRetryableRabbitException(String message) {
        super(message);
    }

    public NonRetryableRabbitException(String message, Throwable cause) {
        super(message, cause);
    }
}
