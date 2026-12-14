package com.example.producer.model;

/**
 * Request payload for creating and publishing an order event.
 */
public record CreateOrderRequest(
        String orderId,
        String customerName,
        String item,
        int quantity,
        double price,
        String queue
) {
    public OrderEvent toEvent() {
        return OrderEvent.builder()
                .orderId(orderId)
                .customerName(customerName)
                .item(item)
                .quantity(quantity)
                .price(price)
                .build();
    }
}
