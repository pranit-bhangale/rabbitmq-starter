package rabbitmq.starter;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.MessageListenerContainer;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import rabbitmq.consumer.handler.AsyncQueueMessageHandler;
import rabbitmq.consumer.handler.QueueMessageHandler;
import rabbitmq.consumer.listener.QueueHandlerRegistrar;
import rabbitmq.core.client.RabbitClient;
import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.exception.NonRetryableRabbitException;
import rabbitmq.core.model.MessageContext;
import rabbitmq.core.model.PublishResult;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@SpringBootTest(
        classes = RabbitStarterIntegrationTest.TestApp.class,
        properties = {
                "spring.application.name=zero-yaml-rabbit-demo",
                "rabbitmq.starter.admin.auto-create-queues=false",
                "rabbitmq.starter.consumer.retry.mode=NON_BLOCKING",
                "rabbitmq.starter.consumer.retry.max-attempts=3",
                "rabbitmq.starter.consumer.retry.backoff.initial-interval=25ms",
                "rabbitmq.starter.consumer.retry.backoff.jitter=0.0"
        }
)
class RabbitStarterIntegrationTest {

    @Autowired
    private RabbitClient rabbitClient;

    @Autowired
    private QueueHandlerRegistrar<Object> registrar;

    @Autowired
    private InMemoryBroker broker;

    @Autowired
    private TestApp app;

    @Test
    void fullAutoConfiguredPipelineHandlesPublishRetryAndDlqRouting() throws Exception {
        assertThat(registrar.getSubscriptions()).hasSize(2);

        // 1. Happy path async produce + consume on virtual thread
        OrderEvent validOrder = new OrderEvent("ord-1", 2);
        PublishResult<OrderEvent> publishResult = rabbitClient.produceAsync("orders.events", validOrder).get();
        assertThat(publishResult.routingKey()).isEqualTo("orders.events");
        assertThat(publishResult.correlationId()).isNotBlank();
        assertThat(publishResult.confirmed()).isTrue();
        assertThat(app.consumed).containsExactly(validOrder);
        assertThat(app.ranOnVirtualThread).isTrue();

        // 2. Transient failure retries up to maxAttempts=3 (2 retries via orders.events.retry) then routes to orders.events.dlq
        OrderEvent flakyOrder = new OrderEvent("flaky-1", 1);
        rabbitClient.send("orders.events", flakyOrder);
        assertThat(app.flakyAttempts.get()).isEqualTo(3);
        assertThat(app.dlqMessages).hasSize(1);
        assertThat(app.dlqMessages.getFirst().payload()).isEqualTo(flakyOrder);
        assertThat(app.dlqMessages.getFirst().retryCount()).isEqualTo(2);
        assertThat(app.dlqMessages.getFirst().header(StarterHeaders.EXCEPTION_MESSAGE)).contains("transient");

        // 3. Non-retryable exception skips retries and routes straight to orders.events.dlq
        OrderEvent poisonOrder = new OrderEvent("poison-1", -1);
        rabbitClient.send("orders.events", poisonOrder);
        assertThat(app.dlqMessages).hasSize(2);
        assertThat(app.dlqMessages.get(1).payload()).isEqualTo(poisonOrder);
        assertThat(app.dlqMessages.get(1).retryCount()).isZero();

        // 4. DLQ replay via RabbitClient.requeueFromDlq
        broker.dlqQueue.add(app.dlqMessages.getFirst().rawMessage());
        int replayed = rabbitClient.requeueFromDlq("orders.events", 5);
        assertThat(replayed).isEqualTo(1);
    }

    public record OrderEvent(String orderId, int quantity) {
    }

    static class InMemoryBroker {
        final Map<String, List<Message>> queues = new ConcurrentHashMap<>();
        final List<Message> dlqQueue = new CopyOnWriteArrayList<>();
        MessageConverter converter;
        MethodInterceptor errorAdvice;
        AsyncQueueMessageHandler<OrderEvent> mainHandler;
        QueueMessageHandler<OrderEvent> dlqHandler;

        void dispatch(String exchange, String routingKey, Message message) {
            if ("rabbitmq.starter.dlx".equals(exchange) && "orders.events.dlq".equals(routingKey)) {
                message.getMessageProperties().setConsumerQueue("orders.events.dlq");
                invokeWithAdvice(() -> dlqHandler.handle(toContext("orders.events.dlq", message)), message);
                return;
            }
            if ("rabbitmq.starter.retry".equals(exchange) && "orders.events.retry".equals(routingKey)) {
                // Simulate TTL expiration returning message to orders.events
                message.getMessageProperties().setConsumerQueue("orders.events");
                dispatch("", "orders.events", message);
                return;
            }
            if ("orders.events".equals(routingKey)) {
                message.getMessageProperties().setConsumerQueue("orders.events");
                invokeWithAdvice(() -> mainHandler.handleAsync(toContext("orders.events", message)).join(), message);
            }
        }

        private void invokeWithAdvice(Runnable action, Message message) {
            try {
                errorAdvice.invoke(new org.aopalliance.intercept.MethodInvocation() {
                    @Override
                    public Object proceed() {
                        action.run();
                        return null;
                    }

                    @Override
                    public Object[] getArguments() {
                        return new Object[]{message};
                    }

                    @Override
                    public java.lang.reflect.Method getMethod() {
                        return null;
                    }

                    @Override
                    public Object getThis() {
                        return InMemoryBroker.this;
                    }

                    @Override
                    public java.lang.reflect.AccessibleObject getStaticPart() {
                        return null;
                    }
                });
            } catch (Throwable t) {
                throw new RuntimeException(t);
            }
        }

        private MessageContext<OrderEvent> toContext(String queue, Message message) {
            MessageProperties props = message.getMessageProperties();
            props.setInferredArgumentType(OrderEvent.class);
            OrderEvent payload = (OrderEvent) converter.fromMessage(message);
            Object rc = props.getHeader(StarterHeaders.RETRY_COUNT);
            int retryCount = rc instanceof Number n ? n.intValue() : 0;
            Map<String, String> headers = new java.util.LinkedHashMap<>();
            props.getHeaders().forEach((k, v) -> {
                if (v != null) headers.put(k, String.valueOf(v));
            });
            return MessageContext.<OrderEvent>builder()
                    .queue(queue)
                    .exchange(props.getReceivedExchange())
                    .routingKey(props.getReceivedRoutingKey())
                    .retryCount(retryCount)
                    .payload(payload)
                    .headers(headers)
                    .correlationId(props.getCorrelationId())
                    .messageId(props.getMessageId())
                    .rawMessage(message)
                    .build();
        }
    }

    @SpringBootApplication
    static class TestApp {

        final List<OrderEvent> consumed = new CopyOnWriteArrayList<>();
        final List<MessageContext<OrderEvent>> dlqMessages = new CopyOnWriteArrayList<>();
        final AtomicInteger flakyAttempts = new AtomicInteger();
        volatile boolean ranOnVirtualThread;

        @Bean
        InMemoryBroker inMemoryBroker() {
            return new InMemoryBroker();
        }

        @Bean
        @Primary
        ConnectionFactory testConnectionFactory() throws Exception {
            ConnectionFactory cf = mock(ConnectionFactory.class);
            Connection conn = mock(Connection.class);
            Channel channel = mock(Channel.class);
            when(cf.isPublisherConfirms()).thenReturn(true);
            when(cf.createConnection()).thenReturn(conn);
            when(conn.isOpen()).thenReturn(true);
            when(conn.createChannel(anyBoolean())).thenReturn(channel);
            when(channel.isOpen()).thenReturn(true);
            when(channel.queueDeclarePassive(anyString())).thenReturn(mock(AMQP.Queue.DeclareOk.class));
            when(channel.basicConsume(anyString(), anyBoolean(), anyString(), anyBoolean(), anyBoolean(), anyMap(), any()))
                    .thenReturn("ctag-1");
            when(channel.basicQos(anyInt())).thenReturn(mock(AMQP.Basic.QosOk.class));
            return cf;
        }

        @Bean
        @Primary
        RabbitTemplate testRabbitTemplate(
                ConnectionFactory cf,
                MessageConverter converter,
                InMemoryBroker broker,
                @Qualifier("rabbitErrorAdvice") MethodInterceptor errorAdvice,
                AsyncQueueMessageHandler<OrderEvent> mainHandler,
                QueueMessageHandler<OrderEvent> dlqHandler
        ) {
            broker.converter = converter;
            broker.errorAdvice = errorAdvice;
            broker.mainHandler = mainHandler;
            broker.dlqHandler = dlqHandler;
            RabbitTemplate template = new RabbitTemplate(cf) {
                @Override
                public void send(String exchange, String routingKey, Message message, CorrelationData correlationData) {
                    if (correlationData != null) {
                        correlationData.getFuture().complete(new CorrelationData.Confirm(true, null));
                    }
                    broker.dispatch(exchange, routingKey, message);
                }

                @Override
                public void send(String exchange, String routingKey, Message message) {
                    broker.dispatch(exchange, routingKey, message);
                }

                @Override
                public Message receive(String queueName) {
                    if ("orders.events.dlq".equals(queueName) && !broker.dlqQueue.isEmpty()) {
                        return broker.dlqQueue.removeFirst();
                    }
                    return null;
                }
            };
            template.setMessageConverter(converter);
            return template;
        }

        @Bean
        AsyncQueueMessageHandler<OrderEvent> orderHandler() {
            return new AsyncQueueMessageHandler<>() {
                @Override
                public String queue() {
                    return "orders.events";
                }

                @Override
                public Class<OrderEvent> payloadType() {
                    return OrderEvent.class;
                }

                @Override
                public CompletableFuture<Void> handleAsync(MessageContext<OrderEvent> context) {
                    return CompletableFuture.runAsync(() -> {
                        ranOnVirtualThread = Thread.currentThread().isVirtual();
                        OrderEvent event = context.payload();
                        if (event == null || event.quantity() <= 0) {
                            throw new NonRetryableRabbitException("Order quantity must be positive");
                        }
                        if (event.orderId().startsWith("flaky")) {
                            flakyAttempts.incrementAndGet();
                            throw new IllegalStateException("transient downstream error");
                        }
                        consumed.add(event);
                    });
                }
            };
        }

        @Bean
        QueueMessageHandler<OrderEvent> orderDlqHandler() {
            return new QueueMessageHandler<>() {
                @Override
                public String queue() {
                    return "orders.events.dlq";
                }

                @Override
                public Class<OrderEvent> payloadType() {
                    return OrderEvent.class;
                }

                @Override
                public void handle(MessageContext<OrderEvent> context) {
                    dlqMessages.add(context);
                }
            };
        }
    }
}
