package rabbitmq.core.topology;

import rabbitmq.core.model.QueueDefinition;

/**
 * Resolves logical queue names via {@link QueueCatalog}, falling back directly to the given name
 * so clients can pass physical queue/routing-key names with zero YAML configuration.
 */
public class DefaultDestinationNameResolver implements DestinationNameResolver {

    private final QueueCatalog queueCatalog;

    public DefaultDestinationNameResolver(QueueCatalog queueCatalog) {
        this.queueCatalog = queueCatalog;
    }

    @Override
    public String resolve(String queueOrLogicalName) {
        if (queueOrLogicalName == null || queueOrLogicalName.isBlank()) {
            throw new IllegalArgumentException("Queue name must not be blank");
        }
        return queueCatalog.find(queueOrLogicalName)
                .map(QueueDefinition::name)
                .orElse(queueOrLogicalName);
    }
}
