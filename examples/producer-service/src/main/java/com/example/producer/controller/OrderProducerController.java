package com.example.producer.controller;

import com.example.producer.model.CreateOrderRequest;
import com.example.producer.model.PublishedOrderRecord;
import com.example.producer.service.OrderProducerService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/orders")
public class OrderProducerController {

    private final OrderProducerService producerService;

    public OrderProducerController(OrderProducerService producerService) {
        this.producerService = producerService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public PublishedOrderRecord produceSync(@RequestBody CreateOrderRequest request) {
        return producerService.publishSync(request);
    }

    @PostMapping("/async")
    @ResponseStatus(HttpStatus.CREATED)
    public CompletableFuture<PublishedOrderRecord> produceAsync(@RequestBody CreateOrderRequest request) {
        return producerService.publishAsync(request);
    }

    @PostMapping("/bulk")
    @ResponseStatus(HttpStatus.CREATED)
    public CompletableFuture<List<PublishedOrderRecord>> produceBulk(@RequestBody List<CreateOrderRequest> requests) {
        return producerService.publishBulkAsync(requests);
    }

    @GetMapping
    public Map<String, Object> listPublishedOrders() {
        List<PublishedOrderRecord> items = producerService.getPublishedOrders();
        return Map.of("count", items.size(), "orders", items);
    }

    @DeleteMapping
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void clearPublishedOrders() {
        producerService.clearHistory();
    }
}
