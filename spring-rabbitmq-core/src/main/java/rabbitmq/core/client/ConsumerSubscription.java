package rabbitmq.core.client;

import java.util.concurrent.CompletableFuture;

/**
 * Handle for a running programmatic or declarative RabbitMQ consumer subscription.
 */
public interface ConsumerSubscription extends AutoCloseable {

    String subscriptionId();

    String queue();

    boolean isRunning();

    void pause();

    void resume();

    CompletableFuture<Void> stopAsync();

    @Override
    default void close() {
        stop();
    }

    void stop();
}
