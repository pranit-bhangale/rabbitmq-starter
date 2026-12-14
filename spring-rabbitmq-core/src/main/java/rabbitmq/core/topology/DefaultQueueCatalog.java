package rabbitmq.core.topology;

import rabbitmq.core.exception.QueueConfigurationException;
import rabbitmq.core.model.QueueDefinition;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe default implementation of {@link QueueCatalog}.
 */
public class DefaultQueueCatalog implements QueueCatalog {

    private final Map<String, QueueDefinition> byLogicalName = new ConcurrentHashMap<>();
    private final Map<String, QueueDefinition> byPhysicalName = new ConcurrentHashMap<>();

    public DefaultQueueCatalog() {
    }

    public DefaultQueueCatalog(Collection<QueueDefinition> initialDefinitions) {
        if (initialDefinitions != null) initialDefinitions.forEach(this::register);
    }

    @Override
    public Optional<QueueDefinition> find(String logicalOrPhysicalName) {
        if (logicalOrPhysicalName == null || logicalOrPhysicalName.isBlank()) return Optional.empty();
        QueueDefinition found = byLogicalName.get(logicalOrPhysicalName);
        if (found == null) found = byPhysicalName.get(logicalOrPhysicalName);
        return Optional.ofNullable(found);
    }

    @Override
    public QueueDefinition getRequired(String logicalOrPhysicalName) {
        return find(logicalOrPhysicalName).orElseThrow(() ->
                new QueueConfigurationException("No queue configuration found for '" + logicalOrPhysicalName + "'"));
    }

    @Override
    public Collection<QueueDefinition> getAll() {
        Map<String, QueueDefinition> unique = new LinkedHashMap<>();
        byPhysicalName.values().forEach(def -> unique.put(def.name(), def));
        return Collections.unmodifiableCollection(unique.values());
    }

    @Override
    public void register(QueueDefinition definition) {
        if (definition == null) return;
        byLogicalName.put(definition.logicalName(), definition);
        byPhysicalName.put(definition.name(), definition);
    }

    @Override
    public boolean contains(String logicalOrPhysicalName) {
        return find(logicalOrPhysicalName).isPresent();
    }
}
