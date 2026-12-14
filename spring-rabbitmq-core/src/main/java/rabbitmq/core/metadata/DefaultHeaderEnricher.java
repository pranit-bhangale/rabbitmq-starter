package rabbitmq.core.metadata;

import rabbitmq.core.constant.StarterHeaders;
import rabbitmq.core.model.MessageEnvelope;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Default {@link HeaderEnricher} populating {@link StarterHeaders#CORRELATION_ID},
 * {@link StarterHeaders#SOURCE_SERVICE}, and {@link StarterHeaders#PUBLISHED_AT}.
 */
public class DefaultHeaderEnricher<V> implements HeaderEnricher<V> {

    private final String sourceService;
    private final CorrelationIdGenerator correlationIdGenerator;

    public DefaultHeaderEnricher(String sourceService, CorrelationIdGenerator correlationIdGenerator) {
        this.sourceService = (sourceService == null || sourceService.isBlank())
                ? "rabbitmq-starter-client" : sourceService;
        this.correlationIdGenerator = correlationIdGenerator;
    }

    @Override
    public Map<String, String> enrich(MessageEnvelope<V> envelope) {
        Map<String, String> headers = new LinkedHashMap<>(envelope.headers());
        String correlationId = envelope.correlationId();
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = headers.getOrDefault(StarterHeaders.CORRELATION_ID, correlationIdGenerator.generate());
        }
        headers.putIfAbsent(StarterHeaders.CORRELATION_ID, correlationId);
        headers.putIfAbsent(StarterHeaders.SOURCE_SERVICE, sourceService);
        headers.putIfAbsent(StarterHeaders.PUBLISHED_AT, envelope.timestamp().toString());
        return headers;
    }
}
