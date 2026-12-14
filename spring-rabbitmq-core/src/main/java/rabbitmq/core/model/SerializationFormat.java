package rabbitmq.core.model;

/**
 * Supported serialization and deserialization formats for RabbitMQ message payloads.
 */
public enum SerializationFormat {
    JSON,
    STRING,
    BYTE_ARRAY,
    CUSTOM
}
