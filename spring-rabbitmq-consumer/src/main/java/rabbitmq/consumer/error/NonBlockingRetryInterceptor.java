package rabbitmq.consumer.error;

import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.topology.DestinationNameResolver;
import rabbitmq.core.topology.RabbitTopologyProvisioner;

import java.util.ArrayList;
import java.util.List;

/**
 * Non-blocking RabbitMQ retry interceptor using broker TTL + DLX retry queues.
 * Frees consumer virtual threads during backoff waits and routes exhausted or
 * non-retryable failures directly to the DLQ via {@link MessageRecoverer}.
 */
public class NonBlockingRetryInterceptor implements MethodInterceptor {

    private static final Logger log = LoggerFactory.getLogger(NonBlockingRetryInterceptor.class);

    private final boolean retryEnabled;
    private final int maxAttempts;
    private final BackOffFactory backOffFactory;
    private final ExceptionClassifier exceptionClassifier;
    private final AmqpTemplate amqpTemplate;
    private final DestinationNameResolver destinationNameResolver;
    private final @Nullable RabbitTopologyProvisioner topologyProvisioner;
    private final @Nullable MessageRecoverer recoverer;
    private final String retryExchangeName;
    private final String retrySuffix;
    private final String dlqSuffix;
    private final List<RabbitFailureListener> failureListeners;

    public NonBlockingRetryInterceptor(
            boolean retryEnabled,
            int maxAttempts,
            BackOffFactory backOffFactory,
            ExceptionClassifier exceptionClassifier,
            AmqpTemplate amqpTemplate,
            DestinationNameResolver destinationNameResolver,
            @Nullable RabbitTopologyProvisioner topologyProvisioner,
            @Nullable MessageRecoverer recoverer,
            String retryExchangeName,
            String retrySuffix,
            String dlqSuffix,
            @Nullable List<RabbitFailureListener> failureListeners
    ) {
        this.retryEnabled = retryEnabled;
        this.maxAttempts = Math.max(1, maxAttempts);
        this.backOffFactory = backOffFactory;
        this.exceptionClassifier = exceptionClassifier;
        this.amqpTemplate = amqpTemplate;
        this.destinationNameResolver = destinationNameResolver;
        this.topologyProvisioner = topologyProvisioner;
        this.recoverer = recoverer;
        this.retryExchangeName = (retryExchangeName == null || retryExchangeName.isBlank())
                ? "rabbitmq.starter.retry" : retryExchangeName;
        this.retrySuffix = (retrySuffix == null || retrySuffix.isBlank()) ? ".retry" : retrySuffix;
        this.dlqSuffix = (dlqSuffix == null || dlqSuffix.isBlank()) ? ".dlq" : dlqSuffix;
        this.failureListeners = failureListeners == null ? List.of() : List.copyOf(failureListeners);
    }

    @Override
    public @Nullable Object invoke(MethodInvocation invocation) throws Throwable {
        try {
            return invocation.proceed();
        } catch (Throwable ex) {
            List<Message> messages = extractMessages(invocation.getArguments());
            if (messages.isEmpty()) {
                throw ex;
            }
            for (Message message : messages) {
                handleFailedMessage(message, ex);
            }
            return null;
        }
    }

    private void handleFailedMessage(Message message, Throwable error) {
        String sourceQueue = RabbitDeadLetterRecoverer.resolveSourceQueue(message);
        int currentRetries = extractRetryCount(message);
        int deliveryAttempt = currentRetries + 1;

        for (RabbitFailureListener listener : failureListeners) {
            listener.onFailure(message, error, deliveryAttempt);
        }

        if (sourceQueue.endsWith(dlqSuffix)) {
            log.error("DLQ consumer failed for message on ['{}']; rejecting without requeue", sourceQueue, error);
            throw new AmqpRejectAndDontRequeueException("DLQ handler failed for queue '" + sourceQueue + "'", error);
        }

        boolean retryable = retryEnabled
                && deliveryAttempt < maxAttempts
                && exceptionClassifier.isRetryable(error);

        if (retryable) {
            int nextRetryCount = currentRetries + 1;
            long delayMillis = backOffFactory.computeDelayMillis(nextRetryCount);
            if (topologyProvisioner != null && !"unknown".equals(sourceQueue)) {
                topologyProvisioner.ensureQueue(sourceQueue);
            }
            String retryRoutingKey = destinationNameResolver.resolveRetry(sourceQueue, retrySuffix);

            MessageProperties retryProps = RabbitDeadLetterRecoverer.cloneProperties(message.getMessageProperties());
            retryProps.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
            retryProps.setExpiration(String.valueOf(delayMillis));
            retryProps.setHeader(StarterHeaders.RETRY_COUNT, nextRetryCount);
            retryProps.setHeader(StarterHeaders.ORIGINAL_QUEUE, sourceQueue);
            if (message.getMessageProperties().getReceivedExchange() != null) {
                retryProps.setHeader(StarterHeaders.ORIGINAL_EXCHANGE, message.getMessageProperties().getReceivedExchange());
            }
            if (message.getMessageProperties().getReceivedRoutingKey() != null) {
                retryProps.setHeader(StarterHeaders.ORIGINAL_ROUTING_KEY, message.getMessageProperties().getReceivedRoutingKey());
            }
            Throwable root = RabbitDeadLetterRecoverer.unwrapListenerException(error);
            retryProps.setHeader(StarterHeaders.EXCEPTION_TYPE, root.getClass().getName());
            retryProps.setHeader(StarterHeaders.EXCEPTION_MESSAGE, root.getMessage() != null ? root.getMessage() : "");

            Message retryMessage = new Message(message.getBody(), retryProps);
            amqpTemplate.send(retryExchangeName, retryRoutingKey, retryMessage);
            for (RabbitFailureListener listener : failureListeners) {
                listener.onRetryScheduled(message, error, nextRetryCount, delayMillis);
            }
            return;
        }

        if (recoverer != null) {
            recoverer.recover(message, error);
            return;
        }
        throw new AmqpRejectAndDontRequeueException("Consumer retries exhausted for queue '" + sourceQueue + "'", error);
    }

    static int extractRetryCount(Message message) {
        Object raw = message.getMessageProperties().getHeader(StarterHeaders.RETRY_COUNT);
        if (raw instanceof Number num) {
            return Math.max(0, num.intValue());
        }
        if (raw instanceof String str) {
            try {
                return Math.max(0, Integer.parseInt(str.trim()));
            } catch (NumberFormatException ignored) {
                return 0;
            }
        }
        return 0;
    }

    private List<Message> extractMessages(Object @Nullable [] args) {
        if (args == null) return List.of();
        List<Message> found = new ArrayList<>();
        for (Object arg : args) {
            if (arg instanceof Message msg) {
                found.add(msg);
            } else if (arg instanceof List<?> list) {
                for (Object item : list) {
                    if (item instanceof Message msg) {
                        found.add(msg);
                    }
                }
            }
        }
        return found;
    }
}
