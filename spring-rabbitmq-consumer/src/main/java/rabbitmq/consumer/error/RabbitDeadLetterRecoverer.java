package rabbitmq.consumer.error;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.topology.RabbitTopologyProvisioner;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;

/**
 * {@link MessageRecoverer} republishing unrecoverable or retry-exhausted RabbitMQ messages
 * to the resolved dead-letter exchange and DLQ with diagnostic headers.
 */
public class RabbitDeadLetterRecoverer implements MessageRecoverer {

    private static final Logger log = LoggerFactory.getLogger(RabbitDeadLetterRecoverer.class);
    private static final int MAX_STACKTRACE_LENGTH = 4096;

    private final AmqpTemplate amqpTemplate;
    private final DeadLetterDestinationResolver destinationResolver;
    private final @Nullable RabbitTopologyProvisioner topologyProvisioner;
    private final boolean includeExceptionHeaders;
    private final String dlqSuffix;
    private final List<RabbitFailureListener> failureListeners;

    public RabbitDeadLetterRecoverer(
            AmqpTemplate amqpTemplate,
            DeadLetterDestinationResolver destinationResolver,
            @Nullable RabbitTopologyProvisioner topologyProvisioner,
            boolean includeExceptionHeaders,
            String dlqSuffix,
            @Nullable List<RabbitFailureListener> failureListeners
    ) {
        this.amqpTemplate = amqpTemplate;
        this.destinationResolver = destinationResolver;
        this.topologyProvisioner = topologyProvisioner;
        this.includeExceptionHeaders = includeExceptionHeaders;
        this.dlqSuffix = (dlqSuffix == null || dlqSuffix.isBlank()) ? ".dlq" : dlqSuffix;
        this.failureListeners = failureListeners == null ? List.of() : List.copyOf(failureListeners);
    }

    @Override
    public void recover(Message message, Throwable cause) {
        String sourceQueue = resolveSourceQueue(message);
        if (sourceQueue.endsWith(dlqSuffix)) {
            log.error("Skipping DLQ republish for message already in DLQ ['{}']", sourceQueue, cause);
            return;
        }
        DeadLetterDestinationResolver.DeadLetterDestination destination = destinationResolver.resolve(message, cause);
        if (topologyProvisioner != null && !sourceQueue.isBlank() && !"unknown".equals(sourceQueue)) {
            topologyProvisioner.ensureQueue(sourceQueue);
        }

        MessageProperties cloned = cloneProperties(message.getMessageProperties());
        cloned.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        cloned.setExpiration(null);
        cloned.setHeader(StarterHeaders.ORIGINAL_QUEUE, sourceQueue);
        if (message.getMessageProperties().getReceivedExchange() != null) {
            cloned.setHeader(StarterHeaders.ORIGINAL_EXCHANGE, message.getMessageProperties().getReceivedExchange());
        }
        if (message.getMessageProperties().getReceivedRoutingKey() != null) {
            cloned.setHeader(StarterHeaders.ORIGINAL_ROUTING_KEY, message.getMessageProperties().getReceivedRoutingKey());
        }
        if (cloned.getHeader(StarterHeaders.RETRY_COUNT) == null) {
            cloned.setHeader(StarterHeaders.RETRY_COUNT, 0);
        }
        if (includeExceptionHeaders && cause != null) {
            Throwable root = unwrapListenerException(cause);
            cloned.setHeader(StarterHeaders.EXCEPTION_TYPE, root.getClass().getName());
            cloned.setHeader(StarterHeaders.EXCEPTION_MESSAGE, root.getMessage() != null ? root.getMessage() : "");
            cloned.setHeader(StarterHeaders.EXCEPTION_STACKTRACE, truncateStackTrace(root));
        }

        Message dlqMessage = new Message(message.getBody(), cloned);
        amqpTemplate.send(destination.exchange(), destination.routingKey(), dlqMessage);
        for (RabbitFailureListener listener : failureListeners) {
            listener.onRecovered(message, cause);
        }
    }

    static MessageProperties cloneProperties(MessageProperties source) {
        MessageProperties target = new MessageProperties();
        target.setHeaders(new java.util.LinkedHashMap<>(source.getHeaders()));
        target.setContentType(source.getContentType());
        target.setContentEncoding(source.getContentEncoding());
        target.setCorrelationId(source.getCorrelationId());
        target.setMessageId(source.getMessageId());
        target.setTimestamp(source.getTimestamp());
        target.setType(source.getType());
        target.setAppId(source.getAppId());
        target.setUserId(source.getUserId());
        target.setPriority(source.getPriority());
        target.setDeliveryMode(source.getDeliveryMode());
        target.setReplyTo(source.getReplyTo());
        return target;
    }

    static String resolveSourceQueue(Message message) {
        MessageProperties props = message.getMessageProperties();
        Object headerQueue = props.getHeader(StarterHeaders.ORIGINAL_QUEUE);
        if (headerQueue instanceof String str && !str.isBlank()) {
            return str;
        }
        if (props.getConsumerQueue() != null && !props.getConsumerQueue().isBlank()) {
            return props.getConsumerQueue();
        }
        if (props.getReceivedRoutingKey() != null && !props.getReceivedRoutingKey().isBlank()) {
            return props.getReceivedRoutingKey();
        }
        return "unknown";
    }

    static Throwable unwrapListenerException(Throwable error) {
        Throwable current = error;
        while (current.getCause() != null
                && "org.springframework.amqp.rabbit.support.ListenerExecutionFailedException"
                .equals(current.getClass().getName())) {
            current = current.getCause();
        }
        return current;
    }

    private static String truncateStackTrace(Throwable throwable) {
        StringWriter sw = new StringWriter();
        throwable.printStackTrace(new PrintWriter(sw));
        String trace = sw.toString();
        return trace.length() > MAX_STACKTRACE_LENGTH
                ? trace.substring(0, MAX_STACKTRACE_LENGTH) + "..."
                : trace;
    }
}
