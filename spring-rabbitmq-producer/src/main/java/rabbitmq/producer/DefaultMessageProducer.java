package rabbitmq.producer;

import org.jspecify.annotations.Nullable;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.core.task.AsyncTaskExecutor;
import rabbitmq.core.exception.RabbitPublishException;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.PublishResult;
import rabbitmq.core.topology.RabbitTopologyProvisioner;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Default {@link MessageProducer} supporting virtual-thread async publishing,
 * correlated publisher confirms, mandatory return detection, and on-demand queue/DLQ provisioning.
 */
public class DefaultMessageProducer<V> implements MessageProducer<V> {

    private static final Duration DEFAULT_SYNC_TIMEOUT = Duration.ofSeconds(30);

    private final RabbitTemplate rabbitTemplate;
    private final MessageFactory<V> messageFactory;
    private final ProducerInterceptorChain<V> interceptorChain;
    private final ProducerFailureHandler<V> failureHandler;
    private final @Nullable RabbitTopologyProvisioner topologyProvisioner;
    private final @Nullable AsyncTaskExecutor taskExecutor;
    private final Duration defaultTimeout;

    public DefaultMessageProducer(
            RabbitTemplate rabbitTemplate,
            MessageFactory<V> messageFactory,
            ProducerInterceptorChain<V> interceptorChain,
            ProducerFailureHandler<V> failureHandler,
            @Nullable RabbitTopologyProvisioner topologyProvisioner,
            @Nullable AsyncTaskExecutor taskExecutor,
            @Nullable Duration defaultTimeout
    ) {
        this.rabbitTemplate = rabbitTemplate;
        this.messageFactory = messageFactory;
        this.interceptorChain = interceptorChain;
        this.failureHandler = failureHandler;
        this.topologyProvisioner = topologyProvisioner;
        this.taskExecutor = taskExecutor;
        this.defaultTimeout = defaultTimeout != null ? defaultTimeout : DEFAULT_SYNC_TIMEOUT;
    }

    @Override
    public CompletableFuture<PublishResult<V>> sendAsync(MessageEnvelope<V> envelope) {
        MessageEnvelope<V> effectiveEnvelope = interceptorChain.applyBeforeSend(envelope);
        MessageFactory.PreparedMessage prepared = messageFactory.create(effectiveEnvelope);
        if (topologyProvisioner != null && prepared.exchange().isBlank()) {
            topologyProvisioner.ensureQueue(prepared.targetQueue());
        }

        if (supportsPublisherConfirms()) {
            CorrelationData correlationData = new CorrelationData(prepared.correlationId());
            return dispatchAsync(() -> {
                rabbitTemplate.send(prepared.exchange(), prepared.routingKey(), prepared.message(), correlationData);
                return correlationData;
            }).thenCompose(cd -> cd.getFuture().thenApply(confirm -> {
                ReturnedMessage returned = cd.getReturned();
                if (returned != null) {
                    throw new RabbitPublishException(
                            prepared.exchange(), prepared.routingKey(),
                            "Message returned by broker (replyCode=" + returned.getReplyCode()
                                    + ", replyText=" + returned.getReplyText() + ")"
                    );
                }
                if (!confirm.isAck()) {
                    throw new RabbitPublishException(
                            prepared.exchange(), prepared.routingKey(),
                            "Broker NACKed message publish: " + confirm.getReason()
                    );
                }
                return toPublishResult(effectiveEnvelope, prepared, true);
            })).handle((result, throwable) -> handleCompletion(effectiveEnvelope, prepared, result, throwable));
        }

        return dispatchAsync(() -> {
            rabbitTemplate.send(prepared.exchange(), prepared.routingKey(), prepared.message());
            return toPublishResult(effectiveEnvelope, prepared, false);
        }).handle((result, throwable) -> handleCompletion(effectiveEnvelope, prepared, result, throwable));
    }

    @Override
    public PublishResult<V> send(MessageEnvelope<V> envelope) {
        return send(envelope, defaultTimeout);
    }

    @Override
    public PublishResult<V> send(MessageEnvelope<V> envelope, Duration timeout) {
        Duration effectiveTimeout = timeout != null ? timeout : defaultTimeout;
        try {
            return sendAsync(envelope).get(effectiveTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new RabbitPublishException(
                    envelope.exchange(), envelope.routingKey(),
                    "Interrupted while publishing message to '" + envelope.routingKey() + "'", ex
            );
        } catch (TimeoutException ex) {
            throw new RabbitPublishException(
                    envelope.exchange(), envelope.routingKey(),
                    "Timed out after " + effectiveTimeout + " publishing to '" + envelope.routingKey() + "'", ex
            );
        } catch (ExecutionException ex) {
            Throwable cause = unwrap(ex);
            if (cause instanceof RabbitPublishException publishException) {
                throw publishException;
            }
            throw new RabbitPublishException(
                    envelope.exchange(), envelope.routingKey(),
                    "Failed to publish message to '" + envelope.routingKey() + "'", cause
            );
        }
    }

    @Override
    public CompletableFuture<List<PublishResult<V>>> sendBatchAsync(List<MessageEnvelope<V>> envelopes) {
        if (envelopes == null || envelopes.isEmpty()) {
            return CompletableFuture.completedFuture(List.of());
        }
        List<CompletableFuture<PublishResult<V>>> futures = envelopes.stream()
                .map(this::sendAsync)
                .toList();
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> futures.stream().map(CompletableFuture::join).toList());
    }

    private <T> CompletableFuture<T> dispatchAsync(java.util.function.Supplier<T> task) {
        return taskExecutor != null
                ? CompletableFuture.supplyAsync(task, taskExecutor)
                : CompletableFuture.supplyAsync(task);
    }

    private boolean supportsPublisherConfirms() {
        ConnectionFactory cf = rabbitTemplate.getConnectionFactory();
        return cf != null && cf.isPublisherConfirms();
    }

    private PublishResult<V> handleCompletion(
            MessageEnvelope<V> envelope,
            MessageFactory.PreparedMessage prepared,
            @Nullable PublishResult<V> result,
            @Nullable Throwable throwable
    ) {
        if (throwable != null) {
            Throwable root = unwrap(throwable);
            interceptorChain.notifyFailure(prepared.message(), root);
            failureHandler.handleFailure(envelope, prepared.message(), root);
            if (root instanceof RabbitPublishException publishEx) {
                throw new CompletionException(publishEx);
            }
            throw new CompletionException(new RabbitPublishException(
                    prepared.exchange(), prepared.routingKey(),
                    "Failed to publish message to '" + prepared.routingKey() + "'", root
            ));
        }
        interceptorChain.notifySuccess(prepared.message(), result);
        return result;
    }

    private PublishResult<V> toPublishResult(
            MessageEnvelope<V> envelope,
            MessageFactory.PreparedMessage prepared,
            boolean confirmed
    ) {
        return PublishResult.<V>builder()
                .exchange(prepared.exchange())
                .routingKey(prepared.routingKey())
                .messageId(prepared.messageId())
                .correlationId(prepared.correlationId())
                .confirmed(confirmed)
                .timestamp(Instant.now())
                .payload(envelope.payload())
                .build();
    }

    private Throwable unwrap(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
