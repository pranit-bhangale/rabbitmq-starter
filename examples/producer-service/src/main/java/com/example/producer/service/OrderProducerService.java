package com.example.producer.service;

import com.example.producer.model.CreateOrderRequest;
import com.example.producer.model.OrderEvent;
import com.example.producer.model.PublishedOrderRecord;
import com.example.producer.store.PublishedOrderStore;
import org.springframework.stereotype.Service;
import rabbitmq.core.client.RabbitClient;
import rabbitmq.core.model.MessageEnvelope;
import rabbitmq.core.model.PublishResult;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Service using {@link RabbitClient} to publish order events synchronously and asynchronously
 * without any manual RabbitMQ configuration.
 */
@Service
public class OrderProducerService {

    public static final String DEFAULT_QUEUE = "orders.events";

    private final RabbitClient rabbitClient;
    private final PublishedOrderStore store;

    public OrderProducerService(RabbitClient rabbitClient, PublishedOrderStore store) {
        this.rabbitClient = rabbitClient;
        this.store = store;
    }

    public PublishedOrderRecord publishSync(CreateOrderRequest request) {
        String queue = resolveQueue(request.queue());
        OrderEvent event = request.toEvent();
        PublishResult<OrderEvent> result = rabbitClient.produce(queue, event);
        PublishedOrderRecord record = toPublishedRecord("SYNC", event, result);
        store.add(record);
        return record;
    }

    public CompletableFuture<PublishedOrderRecord> publishAsync(CreateOrderRequest request) {
        String queue = resolveQueue(request.queue());
        OrderEvent event = request.toEvent();
        return rabbitClient.produceAsync(queue, event)
                .thenApply(result -> {
                    PublishedOrderRecord record = toPublishedRecord("ASYNC", event, result);
                    store.add(record);
                    return record;
                });
    }

    public CompletableFuture<List<PublishedOrderRecord>> publishBulkAsync(List<CreateOrderRequest> requests) {
        List<MessageEnvelope<OrderEvent>> envelopes = requests.stream()
                .map(req -> MessageEnvelope.of(resolveQueue(req.queue()), req.toEvent()))
                .toList();

        return rabbitClient.produceBatchAsync(envelopes)
                .thenApply(results -> results.stream()
                        .map(result -> {
                            PublishedOrderRecord record = toPublishedRecord("BATCH_ASYNC", result.payload(), result);
                            store.add(record);
                            return record;
                        })
                        .toList());
    }

    public List<PublishedOrderRecord> getPublishedOrders() {
        return store.findAll();
    }

    public void clearHistory() {
        store.clear();
    }

    private String resolveQueue(String queue) {
        return (queue == null || queue.isBlank()) ? DEFAULT_QUEUE : queue;
    }

    private PublishedOrderRecord toPublishedRecord(String mode, OrderEvent event, PublishResult<OrderEvent> result) {
        return PublishedOrderRecord.builder()
                .exchange(result.exchange())
                .routingKey(result.routingKey())
                .messageId(result.messageId())
                .correlationId(result.correlationId())
                .confirmed(result.confirmed())
                .publishedAt(result.timestamp())
                .mode(mode)
                .event(event)
                .build();
    }
}
