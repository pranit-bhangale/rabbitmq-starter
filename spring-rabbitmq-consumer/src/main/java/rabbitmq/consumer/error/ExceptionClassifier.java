package rabbitmq.consumer.error;

import java.util.List;

/**
 * Classifies exceptions as retryable or non-retryable (immediate DLQ routing).
 */
public interface ExceptionClassifier {

    boolean isRetryable(Throwable exception);

    List<Class<? extends Exception>> nonRetryableExceptions();
}
