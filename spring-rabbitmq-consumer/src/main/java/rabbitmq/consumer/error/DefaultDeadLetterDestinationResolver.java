package rabbitmq.consumer.error;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.model.QueueDefinition;
import rabbitmq.core.topology.DestinationNameResolver;
import rabbitmq.core.topology.QueueCatalog;

import java.util.Optional;

/**
 * Default {@link DeadLetterDestinationResolver} using {@link QueueCatalog} and
 * {@link DestinationNameResolver}, falling back to {@code <dlx>} and {@code <queue><suffix>}.
 */
public class DefaultDeadLetterDestinationResolver implements DeadLetterDestinationResolver {

    private final QueueCatalog queueCatalog;
    private final DestinationNameResolver destinationNameResolver;
    private final String defaultDlxName;
    private final String dlqSuffix;

    public DefaultDeadLetterDestinationResolver(
            QueueCatalog queueCatalog,
            DestinationNameResolver destinationNameResolver,
            String defaultDlxName,
            String dlqSuffix
    ) {
        this.queueCatalog = queueCatalog;
        this.destinationNameResolver = destinationNameResolver;
        this.defaultDlxName = (defaultDlxName == null || defaultDlxName.isBlank())
                ? "rabbitmq.starter.dlx" : defaultDlxName;
        this.dlqSuffix = (dlqSuffix == null || dlqSuffix.isBlank()) ? ".dlq" : dlqSuffix;
    }

    @Override
    public DeadLetterDestination resolve(Message message, Throwable error) {
        MessageProperties props = message.getMessageProperties();
        String originalQueue = props.getHeader(StarterHeaders.ORIGINAL_QUEUE);
        String sourceQueue = (originalQueue != null && !originalQueue.isBlank())
                ? originalQueue : props.getConsumerQueue();
        if (sourceQueue == null || sourceQueue.isBlank()) {
            sourceQueue = props.getReceivedRoutingKey();
        }
        if (sourceQueue == null || sourceQueue.isBlank()) {
            sourceQueue = "unknown";
        }
        Optional<QueueDefinition> definition = queueCatalog.find(sourceQueue);
        String dlx = definition.map(QueueDefinition::dlxName)
                .filter(name -> !name.isBlank())
                .orElse(defaultDlxName);
        String dlqName = definition.map(QueueDefinition::dlqName)
                .filter(name -> !name.isBlank())
                .orElseGet(() -> destinationNameResolver.resolveDlq(sourceQueue, dlqSuffix));
        String dlqRoutingKey = definition.map(QueueDefinition::dlqRoutingKey)
                .filter(key -> !key.isBlank())
                .orElse(dlqName);
        return new DeadLetterDestination(dlx, dlqRoutingKey, dlqName);
    }
}
