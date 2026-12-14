package rabbitmq.core.model;

/**
 * Supported AMQP exchange types for starter-provisioned queues and bindings.
 */
public enum ExchangeType {
    DIRECT,
    TOPIC,
    FANOUT,
    DEFAULT
}
