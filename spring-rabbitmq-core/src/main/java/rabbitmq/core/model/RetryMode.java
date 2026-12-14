package rabbitmq.core.model;

/**
 * Supported RabbitMQ retry execution strategies.
 */
public enum RetryMode {
    /**
     * Retries in-container using Spring Core retry policy + backoff before routing to DLQ.
     */
    BLOCKING,
    /**
     * Routes failed messages through a broker TTL + DLX retry queue back to the main queue before DLQ.
     */
    NON_BLOCKING
}
