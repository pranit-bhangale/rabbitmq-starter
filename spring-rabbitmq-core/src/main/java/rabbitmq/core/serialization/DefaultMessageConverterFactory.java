package rabbitmq.core.serialization;

import org.jspecify.annotations.Nullable;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.support.converter.DefaultJacksonJavaTypeMapper;
import org.springframework.amqp.support.converter.JacksonJavaTypeMapper;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.amqp.support.converter.SimpleMessageConverter;
import rabbitmq.core.exception.QueueConfigurationException;
import rabbitmq.core.model.SerializationFormat;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Default {@link MessageConverterFactory} using Spring AMQP 4.2's Jackson 3
 * {@link JacksonJsonMessageConverter} with trusted packages defaulting to {@code "*"}.
 */
public class DefaultMessageConverterFactory implements MessageConverterFactory {

    private final JsonMapper jsonMapper;
    private final List<String> trustedPackages;
    private final boolean addTypeHeaders;
    private final @Nullable CustomMessageConverter customConverter;

    public DefaultMessageConverterFactory(
            @Nullable JsonMapper jsonMapper,
            @Nullable List<String> trustedPackages,
            boolean addTypeHeaders,
            @Nullable CustomMessageConverter customConverter
    ) {
        this.jsonMapper = jsonMapper != null ? jsonMapper : JsonMapper.builder().build();
        this.trustedPackages = (trustedPackages == null || trustedPackages.isEmpty())
                ? List.of("*") : List.copyOf(trustedPackages);
        this.addTypeHeaders = addTypeHeaders;
        this.customConverter = customConverter;
    }

    @Override
    public MessageConverter createConverter(SerializationFormat format) {
        return createConverter(format, null);
    }

    @Override
    public MessageConverter createConverter(SerializationFormat format, @Nullable Class<?> targetType) {
        SerializationFormat effective = format == null ? SerializationFormat.JSON : format;
        return switch (effective) {
            case JSON -> createJsonConverter(targetType);
            case STRING -> new StringMessageConverter();
            case BYTE_ARRAY -> new ByteArrayMessageConverter();
            case CUSTOM -> {
                if (customConverter == null) {
                    throw new QueueConfigurationException(
                            "CUSTOM serialization selected, but no CustomMessageConverter bean is registered"
                    );
                }
                yield customConverter;
            }
        };
    }

    private MessageConverter createJsonConverter(@Nullable Class<?> targetType) {
        JacksonJsonMessageConverter converter = new JacksonJsonMessageConverter(
                jsonMapper, trustedPackages.toArray(String[]::new)
        );
        boolean hasExplicitType = targetType != null && targetType != Object.class;
        DefaultJacksonJavaTypeMapper typeMapper = new DefaultJacksonJavaTypeMapper();
        typeMapper.setTrustedPackages(trustedPackages.toArray(String[]::new));
        typeMapper.setTypePrecedence(
                hasExplicitType
                        ? JacksonJavaTypeMapper.TypePrecedence.INFERRED
                        : (addTypeHeaders
                                ? JacksonJavaTypeMapper.TypePrecedence.TYPE_ID
                                : JacksonJavaTypeMapper.TypePrecedence.INFERRED)
        );
        converter.setJavaTypeMapper(typeMapper);
        if (hasExplicitType) {
            return new TypedJacksonMessageConverter(converter, targetType);
        }
        return converter;
    }

    private static final class TypedJacksonMessageConverter implements MessageConverter {

        private final JacksonJsonMessageConverter delegate;
        private final Class<?> targetType;

        private TypedJacksonMessageConverter(JacksonJsonMessageConverter delegate, Class<?> targetType) {
            this.delegate = delegate;
            this.targetType = targetType;
        }

        @Override
        public Message toMessage(Object object, MessageProperties messageProperties) throws MessageConversionException {
            return delegate.toMessage(object, messageProperties);
        }

        @Override
        public Object fromMessage(Message message) throws MessageConversionException {
            message.getMessageProperties().setInferredArgumentType(targetType);
            return delegate.fromMessage(message, targetType);
        }
    }

    private static final class StringMessageConverter extends SimpleMessageConverter {

        @Override
        protected Message createMessage(Object object, MessageProperties messageProperties) {
            if (object instanceof String str) {
                messageProperties.setContentType(MessageProperties.CONTENT_TYPE_TEXT_PLAIN);
                messageProperties.setContentEncoding(StandardCharsets.UTF_8.name());
                return new Message(str.getBytes(StandardCharsets.UTF_8), messageProperties);
            }
            return super.createMessage(object, messageProperties);
        }

        @Override
        public Object fromMessage(Message message) throws MessageConversionException {
            return new String(message.getBody(), StandardCharsets.UTF_8);
        }
    }

    private static final class ByteArrayMessageConverter implements MessageConverter {

        @Override
        public Message toMessage(Object object, MessageProperties messageProperties) throws MessageConversionException {
            if (object instanceof byte[] bytes) {
                messageProperties.setContentType(MessageProperties.CONTENT_TYPE_BYTES);
                return new Message(bytes, messageProperties);
            }
            if (object instanceof String str) {
                messageProperties.setContentType(MessageProperties.CONTENT_TYPE_BYTES);
                return new Message(str.getBytes(StandardCharsets.UTF_8), messageProperties);
            }
            throw new MessageConversionException("Expected byte[] payload, got: " + (object == null ? "null" : object.getClass().getName()));
        }

        @Override
        public Object fromMessage(Message message) throws MessageConversionException {
            return message.getBody();
        }
    }
}
