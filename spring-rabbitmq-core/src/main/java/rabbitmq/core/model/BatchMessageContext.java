package rabbitmq.core.model;

import java.util.Collections;
import java.util.List;

/**
 * Batch of inbound message contexts delivered together in batch consumption mode.
 *
 * @param <V> payload type
 */
public record BatchMessageContext<V>(
        List<MessageContext<V>> messages
) {

    public BatchMessageContext {
        messages = messages == null ? List.of() : Collections.unmodifiableList(messages);
    }

    public int size() {
        return messages.size();
    }

    public boolean isEmpty() {
        return messages.isEmpty();
    }
}
