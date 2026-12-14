# Spring RabbitMQ Starter

A plug-and-play, zero-boilerplate **Spring Boot 4.2.0 / Java 25** RabbitMQ starter library built on `org.springframework.boot:spring-boot-starter-rabbitmq`. All RabbitMQ plumbing—Jackson 3 JSON serialization, correlated publisher confirms, mandatory returns, virtual-thread consumer execution, non-blocking/blocking exponential retries, and Dead-Letter Queue (DLQ) routing—is configured in code by default so client services need **zero RabbitMQ YAML**.

## Modules

1. **`spring-rabbitmq-core`** — Domain models (`MessageEnvelope`, `PublishResult`, `MessageContext`, `BatchMessageContext`, `QueueDefinition`, `StarterHeaders`), unified `RabbitClient` & `ConsumerSubscription`, queue catalog/provisioner (`RabbitTopologyProvisioner` declaring queues, exchanges, `<queue>.dlq`, and `<queue>.retry`), header enrichment, and Jackson 3 `MessageConverterFactory`.
2. **`spring-rabbitmq-producer`** — `MessageProducer`, `DefaultMessageProducer`, `MessageFactory`, `ProducerInterceptorChain`, and `ProducerFailureHandler` with correlated publisher confirms & mandatory return checks.
3. **`spring-rabbitmq-consumer`** — `QueueMessageHandler`, `AsyncQueueMessageHandler`, `QueueBatchMessageHandler`, `RabbitMessageConsumer`, `QueueHandlerRegistrar`, virtual-thread `SimpleMessageListenerContainer` management, non-blocking TTL+DLX & blocking Spring Core retry policies, `RabbitDeadLetterRecoverer`, and `DlqReprocessor`.
4. **`spring-rabbitmq-autoconfigure`** — `@AutoConfiguration` classes, `RabbitProperties`, and `DefaultRabbitClient` automatically enabled out of the box (`matchIfMissing = true`).
5. **`spring-rabbitmq-starter`** — Single starter dependency pulling in `core`, `producer`, `consumer`, `autoconfigure`, `spring-boot-starter-rabbitmq`, and `spring-boot-starter-jackson`.

## Client Dependency Setup

Add a single dependency to your Spring Boot 4.2.0 / Java 25 application:

```xml
<dependency>
    <groupId>io.github.pranit</groupId>
    <artifactId>spring-rabbitmq-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

## Zero-YAML Defaults (Configured in Code)

No `application.yml` or `application.properties` is required for local development:

- **Broker:** `localhost:5672` (`guest`/`guest`, vhost `/`, falls back to `spring.rabbitmq.*` if set)
- **Serialization:** Jackson 3 `JacksonJsonMessageConverter` (`trustedPackages="*"`, type headers enabled)
- **Producer:** Publisher confirms (`CORRELATED`), mandatory returns enabled, persistent delivery mode
- **Virtual Threads & Resilience:** Java 25 `VirtualThreadTaskExecutor` (`rabbit-vt-`), concurrency `3`, prefetch `10`, exponential backoff retries (`maxAttempts=3`, `1s` initial, `2x` multiplier, `NON_BLOCKING` TTL+DLX retry queue by default or `BLOCKING` in-container retry), and automatic `<queue>.dlq` dead-letter routing

Only override environment-specific settings when deploying outside localhost:

```yaml
spring:
  application:
    name: order-service

rabbitmq:
  starter:
    host: rabbitmq-broker
    port: 5672
```

## Plug-and-Play Usage

### 1. Unified `RabbitClient` (Sync & Async Producer + Consumer + DLQ Replay)

```java
@Service
public class OrderService {

    private final RabbitClient rabbitClient;

    public OrderService(RabbitClient rabbitClient) {
        this.rabbitClient = rabbitClient;
    }

    public PublishResult<OrderEvent> publishSync(OrderEvent event) {
        return rabbitClient.produce("orders.events", event);
    }

    public CompletableFuture<PublishResult<OrderEvent>> publishAsync(OrderEvent event) {
        return rabbitClient.produceAsync("orders.events", event);
    }

    public int replayDeadLetters() {
        return rabbitClient.requeueFromDlq("orders.events", 50);
    }
}
```

### 2. Declarative Consumers (`QueueMessageHandler`, `AsyncQueueMessageHandler`, or `@RabbitListener`)

```java
@Component
public class OrderEventHandler implements AsyncQueueMessageHandler<OrderEvent> {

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
        return CompletableFuture.runAsync(() -> process(context.payload()));
    }
}
```

## Build, Test & Install Locally

```bash
mvn clean install
```
