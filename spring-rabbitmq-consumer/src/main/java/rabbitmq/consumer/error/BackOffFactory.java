package rabbitmq.consumer.error;

import org.springframework.util.backoff.BackOff;

/**
 * Factory creating {@link BackOff} policies and computing per-attempt delay intervals for retries.
 */
public interface BackOffFactory {

    BackOff create();

    long computeDelayMillis(int retryAttempt);
}
