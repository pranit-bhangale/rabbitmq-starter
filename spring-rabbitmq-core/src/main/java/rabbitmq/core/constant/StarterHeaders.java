package rabbitmq.core.constant;

/**
 * Standard header names automatically attached and read by the RabbitMQ starter.
 */
public final class StarterHeaders {

    public static final String CORRELATION_ID = "X-Correlation-Id";
    public static final String SOURCE_SERVICE = "X-Source-Service";
    public static final String PUBLISHED_AT = "X-Published-At";
    public static final String RETRY_COUNT = "X-Retry-Count";
    public static final String ORIGINAL_EXCHANGE = "X-Original-Exchange";
    public static final String ORIGINAL_ROUTING_KEY = "X-Original-Routing-Key";
    public static final String ORIGINAL_QUEUE = "X-Original-Queue";
    public static final String EXCEPTION_MESSAGE = "X-Exception-Message";
    public static final String EXCEPTION_TYPE = "X-Exception-Type";
    public static final String EXCEPTION_STACKTRACE = "X-Exception-Stacktrace";

    private StarterHeaders() {
    }
}
