package rabbitmq.core.topology;

import rabbitmq.core.model.QueueDefinition;

import java.util.Collection;
import java.util.Optional;

/**
 * Registry of known {@link QueueDefinition} entries configured or registered at runtime.
 */
public interface QueueCatalog {

    Optional<QueueDefinition> find(String logicalOrPhysicalName);

    QueueDefinition getRequired(String logicalOrPhysicalName);

    Collection<QueueDefinition> getAll();

    void register(QueueDefinition definition);

    boolean contains(String logicalOrPhysicalName);
}
