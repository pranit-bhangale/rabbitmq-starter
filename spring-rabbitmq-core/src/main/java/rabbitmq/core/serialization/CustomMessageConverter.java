package rabbitmq.core.serialization;

import org.springframework.amqp.support.converter.MessageConverter;

/**
 * Marker SPI for client-provided custom {@link MessageConverter} beans used when
 * {@link rabbitmq.core.model.SerializationFormat#CUSTOM} is selected.
 */
public interface CustomMessageConverter extends MessageConverter {
}
