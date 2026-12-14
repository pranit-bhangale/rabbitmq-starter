package rabbitmq.core.exception;

import org.jspecify.annotations.Nullable;

/**
 * Exception thrown when publishing a message to RabbitMQ fails or publisher confirm is NACKed/returned.
 */
public class RabbitPublishException extends RabbitStarterException {

    private final @Nullable String exchange;
    private final String routingKey;

    public RabbitPublishException(@Nullable String exchange, String routingKey, String message) {
        super(message);
        this.exchange = exchange;
        this.routingKey = routingKey;
    }

    public RabbitPublishException(@Nullable String exchange, String routingKey, String message, Throwable cause) {
        super(message, cause);
        this.exchange = exchange;
        this.routingKey = routingKey;
    }

    public @Nullable String getExchange() {
        return exchange;
    }

    public String getRoutingKey() {
        return routingKey;
    }
}
