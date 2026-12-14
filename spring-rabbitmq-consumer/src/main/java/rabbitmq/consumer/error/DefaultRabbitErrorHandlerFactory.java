package rabbitmq.consumer.error;

import org.aopalliance.intercept.MethodInterceptor;
import org.jspecify.annotations.Nullable;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.config.RetryInterceptorBuilder;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryListener;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.Retryable;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.FixedBackOff;
import rabbitmq.core.model.RetryMode;
import rabbitmq.core.topology.DestinationNameResolver;
import rabbitmq.core.topology.RabbitTopologyProvisioner;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Default {@link RabbitErrorHandlerFactory} building either a {@link RetryMode#NON_BLOCKING}
 * broker-TTL retry advice or a {@link RetryMode#BLOCKING} Spring Core {@link RetryPolicy} advice,
 * both backed by DLQ recovery.
 */
public class DefaultRabbitErrorHandlerFactory implements RabbitErrorHandlerFactory {

    private final RetryMode retryMode;
    private final boolean retryEnabled;
    private final int maxAttempts;
    private final BackOffFactory backOffFactory;
    private final ExceptionClassifier exceptionClassifier;
    private final @Nullable MessageRecoverer recoverer;
    private final AmqpTemplate amqpTemplate;
    private final DestinationNameResolver destinationNameResolver;
    private final @Nullable RabbitTopologyProvisioner topologyProvisioner;
    private final String retryExchangeName;
    private final String retrySuffix;
    private final String dlqSuffix;
    private final List<RabbitFailureListener> failureListeners;

    public DefaultRabbitErrorHandlerFactory(
            RetryMode retryMode,
            boolean retryEnabled,
            int maxAttempts,
            BackOffFactory backOffFactory,
            ExceptionClassifier exceptionClassifier,
            @Nullable MessageRecoverer recoverer,
            AmqpTemplate amqpTemplate,
            DestinationNameResolver destinationNameResolver,
            @Nullable RabbitTopologyProvisioner topologyProvisioner,
            String retryExchangeName,
            String retrySuffix,
            String dlqSuffix,
            @Nullable List<RabbitFailureListener> failureListeners
    ) {
        this.retryMode = retryMode != null ? retryMode : RetryMode.NON_BLOCKING;
        this.retryEnabled = retryEnabled;
        this.maxAttempts = Math.max(1, maxAttempts);
        this.backOffFactory = backOffFactory;
        this.exceptionClassifier = exceptionClassifier;
        this.recoverer = recoverer;
        this.amqpTemplate = amqpTemplate;
        this.destinationNameResolver = destinationNameResolver;
        this.topologyProvisioner = topologyProvisioner;
        this.retryExchangeName = retryExchangeName;
        this.retrySuffix = retrySuffix;
        this.dlqSuffix = dlqSuffix;
        this.failureListeners = failureListeners == null ? List.of() : List.copyOf(failureListeners);
    }

    @Override
    public MethodInterceptor create() {
        MessageRecoverer effectiveRecoverer = recoverer != null ? recoverer : new RejectAndDontRequeueRecoverer();
        if (retryMode == RetryMode.NON_BLOCKING) {
            return new NonBlockingRetryInterceptor(
                    retryEnabled, maxAttempts, backOffFactory, exceptionClassifier,
                    amqpTemplate, destinationNameResolver, topologyProvisioner,
                    effectiveRecoverer, retryExchangeName, retrySuffix, dlqSuffix,
                    failureListeners
            );
        }

        BackOff backOff = retryEnabled ? backOffFactory.create() : new FixedBackOff(0L, 0L);
        RetryPolicy retryPolicy = RetryPolicy.builder()
                .backOff(backOff)
                .predicate(exceptionClassifier::isRetryable)
                .build();

        RetryInterceptorBuilder.StatelessRetryInterceptorBuilder builder = RetryInterceptorBuilder.stateless()
                .retryPolicy(retryPolicy)
                .recoverer(effectiveRecoverer);

        if (!failureListeners.isEmpty()) {
            builder.retryListener(new FailureBridgeRetryListener(failureListeners));
        }
        return builder.build();
    }

    private static final class FailureBridgeRetryListener implements RetryListener {

        private final List<RabbitFailureListener> listeners;
        private final ThreadLocal<AtomicInteger> attempts = ThreadLocal.withInitial(AtomicInteger::new);

        private FailureBridgeRetryListener(List<RabbitFailureListener> listeners) {
            this.listeners = listeners;
        }

        @Override
        public void onRetryableExecution(
                RetryPolicy retryPolicy, Retryable<?> retryable,
                org.springframework.core.retry.RetryState state
        ) {
            attempts.get().set(0);
        }

        @Override
        public void onRetryFailure(
                RetryPolicy retryPolicy, Retryable<?> retryable, Throwable throwable
        ) {
            int attempt = attempts.get().incrementAndGet();
            Message dummy = new Message(new byte[0]);
            for (RabbitFailureListener listener : listeners) {
                listener.onFailure(dummy, throwable, attempt);
            }
        }

        @Override
        public void onRetryPolicyExhaustion(
                RetryPolicy retryPolicy, Retryable<?> retryable, RetryException ex
        ) {
            attempts.remove();
        }

        @Override
        public void onRetrySuccess(
                RetryPolicy retryPolicy, Retryable<?> retryable, @Nullable Object result
        ) {
            attempts.remove();
        }
    }
}
