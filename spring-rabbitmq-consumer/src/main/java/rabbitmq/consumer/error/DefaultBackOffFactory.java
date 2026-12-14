package rabbitmq.consumer.error;

import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Default {@link BackOffFactory} supporting fixed or exponential backoff with optional jitter.
 */
public class DefaultBackOffFactory implements BackOffFactory {

    private final Strategy strategy;
    private final int maxAttempts;
    private final Duration initialInterval;
    private final double multiplier;
    private final Duration maxInterval;
    private final double jitter;

    public DefaultBackOffFactory(
            Strategy strategy,
            int maxAttempts,
            Duration initialInterval,
            double multiplier,
            Duration maxInterval,
            double jitter
    ) {
        this.strategy = strategy == null ? Strategy.EXPONENTIAL : strategy;
        this.maxAttempts = Math.max(1, maxAttempts);
        this.initialInterval = initialInterval == null ? Duration.ofSeconds(1) : initialInterval;
        this.multiplier = multiplier < 1.0 ? 2.0 : multiplier;
        this.maxInterval = maxInterval == null ? Duration.ofSeconds(30) : maxInterval;
        this.jitter = Math.max(0.0, jitter);
    }

    @Override
    public BackOff create() {
        long maxRetries = Math.max(0, maxAttempts - 1);
        long initialMs = Math.max(0L, initialInterval.toMillis());
        if (strategy == Strategy.FIXED) {
            return new FixedBackOff(initialMs, maxRetries);
        }
        ExponentialBackOff backOff = new ExponentialBackOff(initialMs, multiplier);
        backOff.setMaxAttempts(maxRetries);
        backOff.setMaxInterval(Math.max(initialMs, maxInterval.toMillis()));
        if (jitter > 0 && initialMs > 0) {
            backOff.setJitter(Math.max(1L, Math.round(initialMs * jitter)));
        }
        return backOff;
    }

    @Override
    public long computeDelayMillis(int retryAttempt) {
        int attempt = Math.max(1, retryAttempt);
        long initialMs = Math.max(1L, initialInterval.toMillis());
        long maxMs = Math.max(initialMs, maxInterval.toMillis());
        double baseDelay = strategy == Strategy.FIXED
                ? initialMs
                : initialMs * Math.pow(multiplier, attempt - 1);
        long capped = Math.min(maxMs, Math.round(baseDelay));
        if (jitter <= 0.0 || capped <= 1L) {
            return capped;
        }
        long jitterRange = Math.max(1L, Math.round(capped * jitter));
        long offset = ThreadLocalRandom.current().nextLong(-jitterRange, jitterRange + 1);
        return Math.max(1L, Math.min(maxMs, capped + offset));
    }

    public enum Strategy {
        FIXED,
        EXPONENTIAL
    }
}
