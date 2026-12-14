package rabbitmq.consumer.error;

import org.springframework.amqp.support.converter.MessageConversionException;
import rabbitmq.core.exception.NonRetryableRabbitException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/**
 * Default {@link ExceptionClassifier} treating {@link NonRetryableRabbitException},
 * {@link MessageConversionException}, {@link IllegalArgumentException}, and any user-configured
 * exception classes (anywhere in the cause chain) as non-retryable.
 */
public class DefaultExceptionClassifier implements ExceptionClassifier {

    private final List<Class<? extends Exception>> nonRetryableExceptions;

    public DefaultExceptionClassifier(List<Class<? extends Exception>> configuredNonRetryable) {
        List<Class<? extends Exception>> all = new ArrayList<>();
        all.add(NonRetryableRabbitException.class);
        all.add(MessageConversionException.class);
        all.add(IllegalArgumentException.class);
        if (configuredNonRetryable != null) {
            all.addAll(configuredNonRetryable);
        }
        this.nonRetryableExceptions = Collections.unmodifiableList(all);
    }

    @Override
    public boolean isRetryable(Throwable exception) {
        Throwable current = exception;
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        while (current != null && visited.add(current)) {
            for (Class<? extends Exception> type : nonRetryableExceptions) {
                if (type.isInstance(current)) {
                    return false;
                }
            }
            current = current.getCause();
        }
        return true;
    }

    @Override
    public List<Class<? extends Exception>> nonRetryableExceptions() {
        return nonRetryableExceptions;
    }
}
