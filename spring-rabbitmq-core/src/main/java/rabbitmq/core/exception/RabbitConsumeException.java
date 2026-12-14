package rabbitmq.core.exception;

import org.jspecify.annotations.Nullable;

/**
 * Exception thrown when consuming or processing a RabbitMQ message fails.
 */
public class RabbitConsumeException extends RabbitStarterException {

    private final @Nullable String queue;
    private final long deliveryTag;

    public RabbitConsumeException(@Nullable String queue, long deliveryTag, String message) {
        super(message);
        this.queue = queue;
        this.deliveryTag = deliveryTag;
    }

    public RabbitConsumeException(@Nullable String queue, long deliveryTag, String message, Throwable cause) {
        super(message, cause);
        this.queue = queue;
        this.deliveryTag = deliveryTag;
    }

    public @Nullable String getQueue() {
        return queue;
    }

    public long getDeliveryTag() {
        return deliveryTag;
    }
}
