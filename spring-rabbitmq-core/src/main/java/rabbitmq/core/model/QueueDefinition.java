package rabbitmq.core.model;

import org.jspecify.annotations.Nullable;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable definition of a RabbitMQ queue, its exchange/routing binding, serialization,
 * retry queue, and dead-letter queue (DLQ) topology settings.
 */
public record QueueDefinition(
        String logicalName,
        String name,
        @Nullable String exchange,
        ExchangeType exchangeType,
        String routingKey,
        boolean durable,
        boolean autoDelete,
        QueueType queueType,
        SerializationFormat serialization,
        @Nullable Class<?> payloadType,
        boolean dlqEnabled,
        @Nullable String dlxName,
        @Nullable String dlqName,
        @Nullable String dlqRoutingKey,
        boolean retryEnabled,
        @Nullable String retryQueueName,
        Map<String, Object> arguments
) {

    public QueueDefinition {
        if (name == null || name.isBlank()) throw new IllegalArgumentException("Queue name must not be blank");
        if (logicalName == null || logicalName.isBlank()) logicalName = name;
        if (exchangeType == null) exchangeType = ExchangeType.DIRECT;
        if (routingKey == null || routingKey.isBlank()) routingKey = name;
        if (queueType == null) queueType = QueueType.CLASSIC;
        if (serialization == null) serialization = SerializationFormat.JSON;
        arguments = arguments == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(arguments));
    }

    public static QueueDefinition of(String name) {
        return builder(name).build();
    }

    public static Builder builder(String name) {
        return new Builder(name);
    }

    public Builder toBuilder() {
        return new Builder(name)
                .logicalName(logicalName)
                .exchange(exchange)
                .exchangeType(exchangeType)
                .routingKey(routingKey)
                .durable(durable)
                .autoDelete(autoDelete)
                .queueType(queueType)
                .serialization(serialization)
                .payloadType(payloadType)
                .dlqEnabled(dlqEnabled)
                .dlxName(dlxName)
                .dlqName(dlqName)
                .dlqRoutingKey(dlqRoutingKey)
                .retryEnabled(retryEnabled)
                .retryQueueName(retryQueueName)
                .arguments(arguments);
    }

    public static final class Builder {
        private final String name;
        private final Map<String, Object> arguments = new LinkedHashMap<>();
        private @Nullable String logicalName;
        private @Nullable String exchange;
        private ExchangeType exchangeType = ExchangeType.DIRECT;
        private @Nullable String routingKey;
        private boolean durable = true;
        private boolean autoDelete = false;
        private QueueType queueType = QueueType.CLASSIC;
        private SerializationFormat serialization = SerializationFormat.JSON;
        private @Nullable Class<?> payloadType = Object.class;
        private boolean dlqEnabled = true;
        private @Nullable String dlxName;
        private @Nullable String dlqName;
        private @Nullable String dlqRoutingKey;
        private boolean retryEnabled = true;
        private @Nullable String retryQueueName;

        private Builder(String name) {
            this.name = name;
            this.logicalName = name;
            this.routingKey = name;
        }

        public Builder logicalName(@Nullable String logicalName) {
            this.logicalName = logicalName;
            return this;
        }

        public Builder exchange(@Nullable String exchange) {
            this.exchange = exchange;
            return this;
        }

        public Builder exchangeType(ExchangeType exchangeType) {
            this.exchangeType = exchangeType;
            return this;
        }

        public Builder routingKey(@Nullable String routingKey) {
            this.routingKey = routingKey;
            return this;
        }

        public Builder durable(boolean durable) {
            this.durable = durable;
            return this;
        }

        public Builder autoDelete(boolean autoDelete) {
            this.autoDelete = autoDelete;
            return this;
        }

        public Builder queueType(QueueType queueType) {
            this.queueType = queueType;
            return this;
        }

        public Builder serialization(SerializationFormat serialization) {
            this.serialization = serialization;
            return this;
        }

        public Builder payloadType(@Nullable Class<?> payloadType) {
            this.payloadType = payloadType;
            return this;
        }

        public Builder dlqEnabled(boolean dlqEnabled) {
            this.dlqEnabled = dlqEnabled;
            return this;
        }

        public Builder dlxName(@Nullable String dlxName) {
            this.dlxName = dlxName;
            return this;
        }

        public Builder dlqName(@Nullable String dlqName) {
            this.dlqName = dlqName;
            return this;
        }

        public Builder dlqRoutingKey(@Nullable String dlqRoutingKey) {
            this.dlqRoutingKey = dlqRoutingKey;
            return this;
        }

        public Builder retryEnabled(boolean retryEnabled) {
            this.retryEnabled = retryEnabled;
            return this;
        }

        public Builder retryQueueName(@Nullable String retryQueueName) {
            this.retryQueueName = retryQueueName;
            return this;
        }

        public Builder argument(String key, Object value) {
            if (key != null && value != null) this.arguments.put(key, value);
            return this;
        }

        public Builder arguments(@Nullable Map<String, Object> arguments) {
            if (arguments != null) this.arguments.putAll(arguments);
            return this;
        }

        public QueueDefinition build() {
            return new QueueDefinition(
                    logicalName, name, exchange, exchangeType,
                    routingKey, durable, autoDelete, queueType,
                    serialization, payloadType, dlqEnabled,
                    dlxName, dlqName, dlqRoutingKey,
                    retryEnabled, retryQueueName, arguments
            );
        }
    }
}
