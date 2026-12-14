package rabbitmq.core;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.support.converter.MessageConverter;
import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.exception.QueueConfigurationException;
import rabbitmq.core.metadata.DefaultHeaderEnricher;
import rabbitmq.core.model.ExchangeType;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.QueueDefinition;
import rabbitmq.core.model.QueueType;
import rabbitmq.core.model.SerializationFormat;
import rabbitmq.core.serialization.DefaultMessageConverterFactory;
import rabbitmq.core.topology.DefaultDestinationNameResolver;
import rabbitmq.core.topology.DefaultQueueCatalog;
import rabbitmq.core.topology.RabbitTopologyProvisioner;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoreModuleUnitTest {

    @Test
    void queueDefinitionCatalogAndNameResolverWork() {
        QueueDefinition definition = QueueDefinition.builder("orders.v1")
                .logicalName("orders")
                .exchange("orders.ex")
                .exchangeType(ExchangeType.TOPIC)
                .routingKey("orders.#")
                .queueType(QueueType.QUORUM)
                .build();

        DefaultQueueCatalog catalog = new DefaultQueueCatalog(List.of(definition));
        DefaultDestinationNameResolver resolver = new DefaultDestinationNameResolver(catalog);
        assertThat(resolver.resolve("orders")).isEqualTo("orders.v1");
        assertThat(resolver.resolve("ad-hoc.queue")).isEqualTo("ad-hoc.queue");
        assertThat(resolver.resolveDlq("orders", ".dlq")).isEqualTo("orders.v1.dlq");
        assertThat(resolver.resolveRetry("orders", ".retry")).isEqualTo("orders.v1.retry");
        assertThat(catalog.getRequired("orders.v1").queueType()).isEqualTo(QueueType.QUORUM);
        assertThatThrownBy(() -> catalog.getRequired("missing"))
                .isInstanceOf(QueueConfigurationException.class);
    }

    @Test
    void topologyProvisionerBuildsMainDlqAndRetryDeclarables() {
        DefaultQueueCatalog catalog = new DefaultQueueCatalog();
        DefaultDestinationNameResolver resolver = new DefaultDestinationNameResolver(catalog);
        RabbitTopologyProvisioner provisioner = new RabbitTopologyProvisioner(
                null, catalog, resolver,
                List.of((def, builder) -> builder.maxLength(5000L)),
                true, true, "rabbitmq.starter.dlx", ".dlq",
                true, "rabbitmq.starter.retry", ".retry",
                QueueType.CLASSIC, Map.of("x-message-ttl", 60000)
        );

        QueueDefinition def = QueueDefinition.builder("payments")
                .exchange("payments.ex")
                .exchangeType(ExchangeType.DIRECT)
                .routingKey("payments.create")
                .build();

        Declarables declarables = provisioner.buildDeclarables(def);
        List<Queue> queues = declarables.getDeclarablesByType(Queue.class);
        List<Binding> bindings = declarables.getDeclarablesByType(Binding.class);

        assertThat(queues).extracting(Queue::getName)
                .containsExactlyInAnyOrder("payments", "payments.dlq", "payments.retry");

        Queue mainQueue = queues.stream().filter(q -> "payments".equals(q.getName())).findFirst().orElseThrow();
        assertThat(mainQueue.getArguments())
                .containsEntry("x-dead-letter-exchange", "rabbitmq.starter.dlx")
                .containsEntry("x-dead-letter-routing-key", "payments.dlq")
                .containsEntry("x-max-length", 5000L)
                .containsEntry("x-message-ttl", 60000);

        Queue retryQueue = queues.stream().filter(q -> "payments.retry".equals(q.getName())).findFirst().orElseThrow();
        assertThat(retryQueue.getArguments())
                .containsEntry("x-dead-letter-exchange", "")
                .containsEntry("x-dead-letter-routing-key", "payments");

        assertThat(bindings).hasSize(3);
    }

    @Test
    void headerEnricherAndMessageEnvelopeBuilderPopulateCorrelationMetadata() {
        MessageEnvelope<String> envelope = MessageEnvelope.<String>builder("orders")
                .exchange("orders.ex")
                .payload("hello")
                .expiration(Duration.ofSeconds(10))
                .priority(5)
                .header("X-Custom", "v1")
                .build();

        DefaultHeaderEnricher<String> enricher = new DefaultHeaderEnricher<>("order-svc", () -> "corr-123");
        Map<String, String> enriched = enricher.enrich(envelope);

        assertThat(enriched)
                .containsEntry(StarterHeaders.CORRELATION_ID, "corr-123")
                .containsEntry(StarterHeaders.SOURCE_SERVICE, "order-svc")
                .containsEntry("X-Custom", "v1")
                .containsKey(StarterHeaders.PUBLISHED_AT);
        assertThat(envelope.expiration()).isEqualTo(Duration.ofSeconds(10));
        assertThat(envelope.priority()).isEqualTo(5);
    }

    @Test
    void converterFactorySupportsTypedJsonIgnoringForeignTypeIdAndStringAndBytes() {
        DefaultMessageConverterFactory factory =
                new DefaultMessageConverterFactory(null, List.of("*"), true, null);

        MessageConverter producerJson = factory.createConverter(SerializationFormat.JSON);
        MessageProperties props = new MessageProperties();
        Message msg = producerJson.toMessage(Map.of("id", "x1", "count", 7), props);
        msg.getMessageProperties().setHeader("__TypeId__", "com.other.service.ForeignDto");

        MessageConverter typedConsumer = factory.createConverter(SerializationFormat.JSON, SampleDto.class);
        Object deserialized = typedConsumer.fromMessage(msg);
        assertThat(deserialized).isEqualTo(new SampleDto("x1", 7));

        MessageConverter stringConverter = factory.createConverter(SerializationFormat.STRING);
        Message textMsg = stringConverter.toMessage("hello", new MessageProperties());
        assertThat(stringConverter.fromMessage(textMsg)).isEqualTo("hello");

        MessageConverter bytesConverter = factory.createConverter(SerializationFormat.BYTE_ARRAY);
        byte[] raw = "raw".getBytes(StandardCharsets.UTF_8);
        Message bytesMsg = bytesConverter.toMessage(raw, new MessageProperties());
        assertThat((byte[]) bytesConverter.fromMessage(bytesMsg)).isEqualTo(raw);
    }

    public record SampleDto(String id, int count) {
    }
}
