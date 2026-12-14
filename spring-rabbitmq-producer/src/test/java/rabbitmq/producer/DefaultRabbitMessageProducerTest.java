package rabbitmq.producer;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import rabbitmq.core.exception.RabbitPublishException;
import rabbitmq.core.metadata.DefaultHeaderEnricher;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.PublishResult;
import rabbitmq.core.model.SerializationFormat;
import rabbitmq.core.serialization.DefaultMessageConverterFactory;
import rabbitmq.core.topology.DefaultDestinationNameResolver;
import rabbitmq.core.topology.DefaultQueueCatalog;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DefaultRabbitMessageProducerTest {

    @Test
    void sendsSyncAsyncAndBatchWithPublisherConfirmsAndInterceptors() throws Exception {
        RabbitTemplate template = mock(RabbitTemplate.class);
        ConnectionFactory cf = mock(ConnectionFactory.class);
        when(cf.isPublisherConfirms()).thenReturn(true);
        when(template.getConnectionFactory()).thenReturn(cf);

        doAnswer(invocation -> {
            CorrelationData cd = invocation.getArgument(3);
            cd.getFuture().complete(new CorrelationData.Confirm(true, null));
            return null;
        }).when(template).send(anyString(), anyString(), any(Message.class), any(CorrelationData.class));

        AtomicBoolean interceptorSuccess = new AtomicBoolean(false);
        RabbitProducerInterceptor<String> interceptor = new RabbitProducerInterceptor<>() {
            @Override
            public MessageEnvelope<String> beforeSend(MessageEnvelope<String> envelope) {
                return envelope.toBuilder().header("X-Intercepted", "yes").build();
            }

            @Override
            public void onSuccess(Message message, PublishResult<String> result) {
                interceptorSuccess.set("yes".equals(message.getMessageProperties().getHeader("X-Intercepted")));
            }
        };

        DefaultMessageProducer<String> producer = buildProducer(template, interceptor, new LoggingFailureHandler<>());

        PublishResult<String> syncResult = producer.produce("orders", "hello");
        assertThat(syncResult.routingKey()).isEqualTo("orders");
        assertThat(syncResult.correlationId()).isEqualTo("corr-1");
        assertThat(syncResult.confirmed()).isTrue();
        assertThat(interceptorSuccess).isTrue();

        List<PublishResult<String>> batch = producer.sendBatchAsync(List.of(
                MessageEnvelope.of("orders", "v1"),
                MessageEnvelope.of("orders", "v2")
        )).get();
        assertThat(batch).hasSize(2).allMatch(PublishResult::confirmed);
    }

    @Test
    @SuppressWarnings("unchecked")
    void invokesFailureHandlerOnNackOrReturnedMessage() {
        RabbitTemplate template = mock(RabbitTemplate.class);
        ConnectionFactory cf = mock(ConnectionFactory.class);
        when(cf.isPublisherConfirms()).thenReturn(true);
        when(template.getConnectionFactory()).thenReturn(cf);

        doAnswer(invocation -> {
            CorrelationData cd = invocation.getArgument(3);
            cd.setReturned(new ReturnedMessage(new Message(new byte[0]), 312, "NO_ROUTE", "", "missing"));
            cd.getFuture().complete(new CorrelationData.Confirm(true, null));
            return null;
        }).when(template).send(anyString(), anyString(), any(Message.class), any(CorrelationData.class));

        ProducerFailureHandler<String> failureHandler = mock(ProducerFailureHandler.class);
        DefaultMessageProducer<String> producer = buildProducer(template, new RabbitProducerInterceptor<>() {}, failureHandler);

        assertThatThrownBy(() -> producer.produce("missing", "payload"))
                .isInstanceOf(RabbitPublishException.class)
                .hasMessageContaining("NO_ROUTE");
        verify(failureHandler).handleFailure(any(), any(), any());
    }

    private DefaultMessageProducer<String> buildProducer(
            RabbitTemplate template,
            RabbitProducerInterceptor<String> interceptor,
            ProducerFailureHandler<String> failureHandler
    ) {
        DefaultQueueCatalog catalog = new DefaultQueueCatalog();
        DefaultMessageFactory<String> messageFactory = new DefaultMessageFactory<>(
                new DefaultDestinationNameResolver(catalog),
                catalog,
                new DefaultHeaderEnricher<>("test-svc", () -> "corr-1"),
                new DefaultMessageConverterFactory(null, List.of("*"), true, null),
                SerializationFormat.JSON,
                ""
        );
        return new DefaultMessageProducer<>(
                template, messageFactory,
                new ProducerInterceptorChain<>(List.of(interceptor)),
                failureHandler, null, null, Duration.ofSeconds(5)
        );
    }
}
