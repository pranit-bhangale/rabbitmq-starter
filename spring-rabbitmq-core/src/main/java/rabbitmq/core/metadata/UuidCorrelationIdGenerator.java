package rabbitmq.core.metadata;

import java.util.UUID;

/**
 * Default {@link CorrelationIdGenerator} producing random UUID strings.
 */
public class UuidCorrelationIdGenerator implements CorrelationIdGenerator {

    @Override
    public String generate() {
        return UUID.randomUUID().toString();
    }
}
