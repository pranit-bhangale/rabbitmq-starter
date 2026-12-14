package rabbitmq.core.topology;

/**
 * Resolves logical queue/destination keys to physical queue, DLQ, and retry queue names.
 */
@FunctionalInterface
public interface DestinationNameResolver {

    String resolve(String queueOrLogicalName);

    default String resolveDlq(String queueOrLogicalName, String dlqSuffix) {
        String base = resolve(queueOrLogicalName);
        String effectiveSuffix = (dlqSuffix == null || dlqSuffix.isBlank()) ? ".dlq" : dlqSuffix;
        return base.endsWith(effectiveSuffix) ? base : base + effectiveSuffix;
    }

    default String resolveRetry(String queueOrLogicalName, String retrySuffix) {
        String base = resolve(queueOrLogicalName);
        String effectiveSuffix = (retrySuffix == null || retrySuffix.isBlank()) ? ".retry" : retrySuffix;
        return base.endsWith(effectiveSuffix) ? base : base + effectiveSuffix;
    }
}
