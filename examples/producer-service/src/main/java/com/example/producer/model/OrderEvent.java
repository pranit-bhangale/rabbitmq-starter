package com.example.producer.model;

import java.time.Instant;

/**
 * Domain event published by the producer service.
 */
public record OrderEvent(
        String orderId,
        String customerName,
        String item,
        int quantity,
        double price,
        Instant createdAt
) {

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private String orderId;
        private String customerName;
        private String item;
        private int quantity;
        private double price;
        private Instant createdAt = Instant.now();

        private Builder() {
        }

        public Builder orderId(String orderId) {
            this.orderId = orderId;
            return this;
        }

        public Builder customerName(String customerName) {
            this.customerName = customerName;
            return this;
        }

        public Builder item(String item) {
            this.item = item;
            return this;
        }

        public Builder quantity(int quantity) {
            this.quantity = quantity;
            return this;
        }

        public Builder price(double price) {
            this.price = price;
            return this;
        }

        public Builder createdAt(Instant createdAt) {
            this.createdAt = createdAt;
            return this;
        }

        public OrderEvent build() {
            return new OrderEvent(orderId, customerName, item, quantity, price, createdAt);
        }
    }
}
