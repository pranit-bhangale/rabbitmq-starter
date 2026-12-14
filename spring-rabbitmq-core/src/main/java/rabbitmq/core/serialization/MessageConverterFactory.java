package rabbitmq.core.serialization;

import org.jspecify.annotations.Nullable;
import org.springframework.amqp.support.converter.MessageConverter;
import rabbitmq.core.model.SerializationFormat;

/**
 * Factory creating Spring AMQP {@link MessageConverter} instances for JSON, String, byte[], or custom formats.
 */
public interface MessageConverterFactory {

    MessageConverter createConverter(SerializationFormat format);

    MessageConverter createConverter(SerializationFormat format, @Nullable Class<?> targetType);
}
