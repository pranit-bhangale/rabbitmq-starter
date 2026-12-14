package rabbitmq.consumer;

import org.aopalliance.intercept.MethodInvocation;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpTemplate;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.config.StatelessRetryOperationsInterceptor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.util.backoff.ExponentialBackOff;
import org.springframework.util.backoff.FixedBackOff;
import rabbitmq.consumer.error.DefaultBackOffFactory;
import rabbitmq.consumer.error.DefaultDeadLetterDestinationResolver;
import rabbitmq.consumer.error.DefaultExceptionClassifier;
import rabbitmq.consumer.error.DefaultRabbitErrorHandlerFactory;
import rabbitmq.consumer.error.NonBlockingRetryInterceptor;
import rabbitmq.consumer.error.RabbitDeadLetterRecoverer;
import rabbitmq.consumer.error.RabbitFailureListener;
import rabbitmq.consumer.handler.AsyncQueueMessageHandler;
import rabbitmq.consumer.handler.QueueBatchMessageHandler;
import rabbitmq.consumer.handler.QueueMessageHandler;
import rabbitmq.consumer.listener.QueueHandlerRegistrar;
import rabbitmq.consumer.listener.RabbitMessageConsumer;
import rabbitmq.consumer.retry.DlqReprocessor;
import rabbitmq.core.client.ConsumerSubscription;
import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.exception.NonRetryableRabbitException;
import rabbitmq.core.model.BatchMessageContext;
import rabbitmq.core.model.MessageContext;
import rabbitmq.core.model.QueueDefinition;
import rabbitmq.core.model.RetryMode;
import rabbitmq.core.topology.DefaultDestinationNameResolver;
import rabbitmq.core.topology.DefaultQueueCatalog;
import rabbitmq.core.topology.RabbitTopologyProvisioner;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ConsumerModuleUnitTest {

    @Test
    void classifiesNonRetryableExceptionsAndNestedCauses() {
        DefaultExceptionClassifier classifier = new DefaultExceptionClassifier(List.of(IllegalStateException.class));
        assertThat(classifier.isRetryable(new NonRetryableRabbitException("bad"))).isFalse();
        assertThat(classifier.isRetryable(new RuntimeException(new IllegalArgumentException("nested")))).isFalse();
        assertThat(classifier.isRetryable(new MessageConversionException("bad json"))).isFalse();
        assertThat(classifier.isRetryable(new IllegalStateException("custom"))).isFalse();
        assertThat(classifier.isRetryable(new RuntimeException("transient"))).isTrue();
    }

    @Test
    void buildsBackOffPoliciesAndComputesExponentialDelays() {
        DefaultBackOffFactory expFactory = new DefaultBackOffFactory(
                DefaultBackOffFactory.Strategy.EXPONENTIAL, 4,
                Duration.ofMillis(500), 2.0, Duration.ofSeconds(10), 0.0
        );
        assertThat(expFactory.create()).isInstanceOf(ExponentialBackOff.class);
        assertThat(expFactory.computeDelayMillis(1)).isEqualTo(500L);
        assertThat(expFactory.computeDelayMillis(2)).isEqualTo(1000L);
        assertThat(expFactory.computeDelayMillis(3)).isEqualTo(2000L);

        DefaultBackOffFactory fixedFactory = new DefaultBackOffFactory(
                DefaultBackOffFactory.Strategy.FIXED, 3,
                Duration.ofMillis(200), 2.0, Duration.ofSeconds(5), 0.0
        );
        assertThat(fixedFactory.create()).isInstanceOf(FixedBackOff.class);
        assertThat(fixedFactory.computeDelayMillis(2)).isEqualTo(200L);
    }

    @Test
    void nonBlockingRetrySchedulesRetryThenRoutesToDlqWhenExhausted() throws Throwable {
        DefaultQueueCatalog catalog = new DefaultQueueCatalog(List.of(QueueDefinition.of("orders")));
        DefaultDestinationNameResolver resolver = new DefaultDestinationNameResolver(catalog);
        AmqpTemplate amqpTemplate = mock(AmqpTemplate.class);
        RabbitFailureListener failureListener = mock(RabbitFailureListener.class);
        DefaultDeadLetterDestinationResolver dlqResolver =
                new DefaultDeadLetterDestinationResolver(catalog, resolver, "rabbitmq.starter.dlx", ".dlq");
        RabbitDeadLetterRecoverer recoverer = new RabbitDeadLetterRecoverer(
                amqpTemplate, dlqResolver, null, true, ".dlq", List.of(failureListener)
        );
        DefaultBackOffFactory backOffFactory = new DefaultBackOffFactory(
                DefaultBackOffFactory.Strategy.EXPONENTIAL, 3,
                Duration.ofMillis(100), 2.0, Duration.ofSeconds(1), 0.0
        );
        NonBlockingRetryInterceptor interceptor = new NonBlockingRetryInterceptor(
                true, 3, backOffFactory, new DefaultExceptionClassifier(List.of()),
                amqpTemplate, resolver, null, recoverer,
                "rabbitmq.starter.retry", ".retry", ".dlq", List.of(failureListener)
        );

        // Attempt 1 (retryCount = 0) -> schedules retry 1 with 100ms TTL on orders.retry
        MessageProperties firstProps = new MessageProperties();
        firstProps.setConsumerQueue("orders");
        Message firstMsg = new Message("{}".getBytes(StandardCharsets.UTF_8), firstProps);
        MethodInvocation firstInvocation = mockInvocation(firstMsg, new RuntimeException("transient"));
        interceptor.invoke(firstInvocation);

        verify(amqpTemplate).send(eq("rabbitmq.starter.retry"), eq("orders.retry"), any(Message.class));
        verify(failureListener).onRetryScheduled(eq(firstMsg), any(), eq(1), eq(100L));

        // Attempt 3 (retryCount = 2 == maxAttempts - 1) -> exhausted -> routes to DLQ
        MessageProperties thirdProps = new MessageProperties();
        thirdProps.setConsumerQueue("orders");
        thirdProps.setHeader(StarterHeaders.RETRY_COUNT, 2);
        Message thirdMsg = new Message("{}".getBytes(StandardCharsets.UTF_8), thirdProps);
        MethodInvocation thirdInvocation = mockInvocation(thirdMsg, new RuntimeException("still failing"));
        interceptor.invoke(thirdInvocation);

        verify(amqpTemplate).send(eq("rabbitmq.starter.dlx"), eq("orders.dlq"), any(Message.class));
        verify(failureListener).onRecovered(eq(thirdMsg), any());

        // Non-retryable exception -> skips retry and routes immediately to DLQ
        MessageProperties nonRetryProps = new MessageProperties();
        nonRetryProps.setConsumerQueue("orders");
        Message nonRetryMsg = new Message("{}".getBytes(StandardCharsets.UTF_8), nonRetryProps);
        MethodInvocation nonRetryInvocation = mockInvocation(nonRetryMsg, new NonRetryableRabbitException("poison"));
        interceptor.invoke(nonRetryInvocation);

        verify(failureListener).onRecovered(eq(nonRetryMsg), any());
    }

    @Test
    void blockingRetryBuildsStatelessRetryOperationsInterceptor() {
        DefaultQueueCatalog catalog = new DefaultQueueCatalog();
        DefaultDestinationNameResolver resolver = new DefaultDestinationNameResolver(catalog);
        DefaultRabbitErrorHandlerFactory factory = new DefaultRabbitErrorHandlerFactory(
                RetryMode.BLOCKING, true, 3,
                new DefaultBackOffFactory(DefaultBackOffFactory.Strategy.FIXED, 3, Duration.ofMillis(10), 1.0, Duration.ofSeconds(1), 0.0),
                new DefaultExceptionClassifier(List.of()),
                null, mock(AmqpTemplate.class), resolver, null,
                "rabbitmq.starter.retry", ".retry", ".dlq", List.of()
        );
        assertThat(factory.create()).isInstanceOf(StatelessRetryOperationsInterceptor.class);
    }

    @Test
    @SuppressWarnings("unchecked")
    void registersHandlersInQueueHandlerRegistrarAndRequeuesDlq() {
        RabbitMessageConsumer<String> messageConsumer = mock(RabbitMessageConsumer.class);
        ConsumerSubscription sub = mock(ConsumerSubscription.class);
        when(messageConsumer.consume(any(), any(), any(), any())).thenReturn(sub);
        when(messageConsumer.consumeAsync(any(), any(), any(), any())).thenReturn(sub);
        when(messageConsumer.consumeBatch(any(), any(), any(), any())).thenReturn(sub);
        RabbitTopologyProvisioner provisioner = mock(RabbitTopologyProvisioner.class);

        QueueMessageHandler<String> syncHandler = new QueueMessageHandler<>() {
            @Override
            public String queue() {
                return "orders";
            }

            @Override
            public void handle(MessageContext<String> context) {
            }
        };
        AsyncQueueMessageHandler<String> asyncHandler = new AsyncQueueMessageHandler<>() {
            @Override
            public String queue() {
                return "payments";
            }

            @Override
            public CompletableFuture<Void> handleAsync(MessageContext<String> context) {
                return CompletableFuture.completedFuture(null);
            }
        };
        QueueBatchMessageHandler<String> batchHandler = new QueueBatchMessageHandler<>() {
            @Override
            public String queue() {
                return "audit";
            }

            @Override
            public void handle(BatchMessageContext<String> context) {
            }
        };

        QueueHandlerRegistrar<String> registrar = new QueueHandlerRegistrar<>(
                messageConsumer,
                new DefaultDestinationNameResolver(new DefaultQueueCatalog()),
                provisioner,
                List.of(syncHandler),
                List.of(asyncHandler),
                List.of(batchHandler)
        );
        registrar.afterSingletonsInstantiated();
        assertThat(registrar.getSubscriptions()).hasSize(3);
        registrar.destroy();

        RabbitTemplate template = mock(RabbitTemplate.class);
        MessageProperties dlqProps = new MessageProperties();
        dlqProps.setHeader(StarterHeaders.RETRY_COUNT, 3);
        dlqProps.setHeader(StarterHeaders.EXCEPTION_MESSAGE, "boom");
        when(template.receive("orders.dlq"))
                .thenReturn(new Message("{}".getBytes(StandardCharsets.UTF_8), dlqProps))
                .thenReturn(null);
        DlqReprocessor reprocessor = new DlqReprocessor(template, new DefaultDestinationNameResolver(new DefaultQueueCatalog()), ".dlq");
        int count = reprocessor.requeue("orders", 10);
        assertThat(count).isEqualTo(1);
        verify(template).send(eq(""), eq("orders"), any(Message.class));
    }

    private MethodInvocation mockInvocation(Message message, Throwable toThrow) throws Throwable {
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getArguments()).thenReturn(new Object[]{message});
        when(invocation.proceed()).thenThrow(toThrow);
        return invocation;
    }
}
