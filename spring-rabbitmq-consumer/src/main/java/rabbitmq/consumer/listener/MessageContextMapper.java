package rabbitmq.consumer.listener;

import org.jspecify.annotations.Nullable;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.support.converter.MessageConverter;
import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.model.MessageContext;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Converts a Spring AMQP {@link Message} into a typed {@link MessageContext}.
 */
public final class MessageContextMapper {

    private MessageContextMapper() {
    }

    @SuppressWarnings("unchecked")
    public static <V> MessageContext<V> toContext(
            String queue,
            Message message,
            MessageConverter converter
    ) {
        MessageProperties props = message.getMessageProperties();
        V payload = (V) converter.fromMessage(message);

        Map<String, String> headers = new LinkedHashMap<>();
        props.getHeaders().forEach((k, v) -> {
            if (v != null) {
                headers.put(k, String.valueOf(v));
            }
        });

        String correlationId = props.getCorrelationId();
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = headers.get(StarterHeaders.CORRELATION_ID);
        }
        int retryCount = parseRetryCount(props.getHeader(StarterHeaders.RETRY_COUNT));
        Instant timestamp = props.getTimestamp() != null ? props.getTimestamp().toInstant() : Instant.now();
        String effectiveQueue = (props.getConsumerQueue() != null && !props.getConsumerQueue().isBlank())
                ? props.getConsumerQueue() : queue;

        return MessageContext.<V>builder()
                .queue(effectiveQueue)
                .exchange(props.getReceivedExchange())
                .routingKey(props.getReceivedRoutingKey())
                .deliveryTag(props.getDeliveryTag())
                .redelivered(Boolean.TRUE.equals(props.isRedelivered()))
                .retryCount(retryCount)
                .timestamp(timestamp)
                .payload(payload)
                .headers(headers)
                .correlationId(correlationId)
                .messageId(props.getMessageId())
                .rawMessage(message)
                .build();
    }

    private static int parseRetryCount(@Nullable Object value) {
        if (value instanceof Number number) {
            return Math.max(0, number.intValue());
        }
        if (value instanceof String str) {
            try {
                return Math.max(0, Integer.parseInt(str.trim()));
            } catch (NumberFormatException ignored) {
                return 0;
            }
        }
        return 0;
    }
}
