package rabbitmq.consumer.retry;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.topology.DestinationNameResolver;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Utility for replaying dead-lettered messages from {@code <queue>.dlq} back to the main queue.
 */
public class DlqReprocessor {

    private final RabbitTemplate rabbitTemplate;
    private final DestinationNameResolver destinationNameResolver;
    private final String dlqSuffix;

    public DlqReprocessor(
            RabbitTemplate rabbitTemplate,
            DestinationNameResolver destinationNameResolver,
            String dlqSuffix
    ) {
        this.rabbitTemplate = rabbitTemplate;
        this.destinationNameResolver = destinationNameResolver;
        this.dlqSuffix = (dlqSuffix == null || dlqSuffix.isBlank()) ? ".dlq" : dlqSuffix;
    }

    /**
     * Requeues up to {@code maxMessages} messages from the queue's DLQ back onto the target queue,
     * resetting retry counters and clearing prior exception diagnostic headers.
     *
     * @return number of messages replayed
     */
    public int requeue(String queue, int maxMessages) {
        if (maxMessages <= 0) return 0;
        String physicalQueue = destinationNameResolver.resolve(queue);
        String dlqName = destinationNameResolver.resolveDlq(physicalQueue, dlqSuffix);
        int replayed = 0;
        for (int i = 0; i < maxMessages; i++) {
            Message dlqMessage = rabbitTemplate.receive(dlqName);
            if (dlqMessage == null) {
                break;
            }
            MessageProperties cleanProps = sanitizePropertiesForReplay(dlqMessage.getMessageProperties());
            Message replayMessage = new Message(dlqMessage.getBody(), cleanProps);
            rabbitTemplate.send("", physicalQueue, replayMessage);
            replayed++;
        }
        return replayed;
    }

    private MessageProperties sanitizePropertiesForReplay(MessageProperties source) {
        MessageProperties target = new MessageProperties();
        Map<String, Object> headers = new LinkedHashMap<>(source.getHeaders());
        headers.put(StarterHeaders.RETRY_COUNT, 0);
        headers.remove(StarterHeaders.EXCEPTION_MESSAGE);
        headers.remove(StarterHeaders.EXCEPTION_TYPE);
        headers.remove(StarterHeaders.EXCEPTION_STACKTRACE);
        target.setHeaders(headers);
        target.setContentType(source.getContentType());
        target.setContentEncoding(source.getContentEncoding());
        target.setCorrelationId(source.getCorrelationId());
        target.setMessageId(source.getMessageId());
        target.setTimestamp(source.getTimestamp());
        target.setType(source.getType());
        target.setDeliveryMode(source.getDeliveryMode());
        target.setPriority(source.getPriority());
        return target;
    }
}
