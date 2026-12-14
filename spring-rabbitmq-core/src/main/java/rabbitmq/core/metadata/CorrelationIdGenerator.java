package rabbitmq.core.metadata;

/**
 * Generates correlation IDs for outbound messages that do not carry one.
 */
@FunctionalInterface
public interface CorrelationIdGenerator {

    String generate();
}
