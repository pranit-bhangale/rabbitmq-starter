package rabbitmq.autoconfigure.properties;

import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.boot.context.properties.ConfigurationProperties;
import rabbitmq.consumer.error.DefaultBackOffFactory;
import rabbitmq.core.model.ExchangeType;
import rabbitmq.core.model.QueueType;
import rabbitmq.core.model.RetryMode;
import rabbitmq.core.model.SerializationFormat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Configuration properties for Spring RabbitMQ Starter.
 */
@ConfigurationProperties(prefix = "rabbitmq.starter")
public class RabbitProperties {

    private final SslProperties ssl = new SslProperties();
    private final AdminProperties admin = new AdminProperties();
    private final ProducerProperties producer = new ProducerProperties();
    private final ConsumerProperties consumer = new ConsumerProperties();
    private boolean enabled = true;
    private String host = "localhost";
    private int port = 5672;
    private String addresses;
    private String username = "guest";
    private String password = "guest";
    private String virtualHost = "/";
    private Duration connectionTimeout = Duration.ofSeconds(15);
    private String clientId;
    private boolean virtualThreads = true;
    private boolean observationEnabled = true;
    private Map<String, QueueProperties> queues = new LinkedHashMap<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public String getAddresses() {
        return addresses;
    }

    public void setAddresses(String addresses) {
        this.addresses = addresses;
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public String getVirtualHost() {
        return virtualHost;
    }

    public void setVirtualHost(String virtualHost) {
        this.virtualHost = virtualHost;
    }

    public Duration getConnectionTimeout() {
        return connectionTimeout;
    }

    public void setConnectionTimeout(Duration connectionTimeout) {
        this.connectionTimeout = connectionTimeout;
    }

    public String getClientId() {
        return clientId;
    }

    public void setClientId(String clientId) {
        this.clientId = clientId;
    }

    public boolean isVirtualThreads() {
        return virtualThreads;
    }

    public void setVirtualThreads(boolean virtualThreads) {
        this.virtualThreads = virtualThreads;
    }

    public boolean isObservationEnabled() {
        return observationEnabled;
    }

    public void setObservationEnabled(boolean observationEnabled) {
        this.observationEnabled = observationEnabled;
    }

    public SslProperties getSsl() {
        return ssl;
    }

    public AdminProperties getAdmin() {
        return admin;
    }

    public Map<String, QueueProperties> getQueues() {
        return queues;
    }

    public void setQueues(Map<String, QueueProperties> queues) {
        this.queues = queues;
    }

    public ProducerProperties getProducer() {
        return producer;
    }

    public ConsumerProperties getConsumer() {
        return consumer;
    }

    public static class SslProperties {
        private boolean enabled = false;
        private String bundle;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getBundle() {
            return bundle;
        }

        public void setBundle(String bundle) {
            this.bundle = bundle;
        }
    }

    public static class AdminProperties {
        private boolean enabled = true;
        private boolean autoCreateQueues = true;
        private QueueType defaultQueueType = QueueType.CLASSIC;
        private Map<String, Object> defaultQueueArguments = new LinkedHashMap<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isAutoCreateQueues() {
            return autoCreateQueues;
        }

        public void setAutoCreateQueues(boolean autoCreateQueues) {
            this.autoCreateQueues = autoCreateQueues;
        }

        public QueueType getDefaultQueueType() {
            return defaultQueueType;
        }

        public void setDefaultQueueType(QueueType defaultQueueType) {
            this.defaultQueueType = defaultQueueType;
        }

        public Map<String, Object> getDefaultQueueArguments() {
            return defaultQueueArguments;
        }

        public void setDefaultQueueArguments(Map<String, Object> defaultQueueArguments) {
            this.defaultQueueArguments = defaultQueueArguments;
        }
    }

    public static class QueueProperties {
        private String name;
        private String exchange;
        private ExchangeType exchangeType = ExchangeType.DIRECT;
        private String routingKey;
        private boolean durable = true;
        private boolean autoDelete = false;
        private QueueType queueType = QueueType.CLASSIC;
        private SerializationFormat serialization = SerializationFormat.JSON;
        private Class<?> payloadType;
        private boolean dlqEnabled = true;
        private String dlxName;
        private String dlqName;
        private String dlqRoutingKey;
        private boolean retryEnabled = true;
        private String retryQueueName;
        private Map<String, Object> arguments = new LinkedHashMap<>();

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public String getExchange() {
            return exchange;
        }

        public void setExchange(String exchange) {
            this.exchange = exchange;
        }

        public ExchangeType getExchangeType() {
            return exchangeType;
        }

        public void setExchangeType(ExchangeType exchangeType) {
            this.exchangeType = exchangeType;
        }

        public String getRoutingKey() {
            return routingKey;
        }

        public void setRoutingKey(String routingKey) {
            this.routingKey = routingKey;
        }

        public boolean isDurable() {
            return durable;
        }

        public void setDurable(boolean durable) {
            this.durable = durable;
        }

        public boolean isAutoDelete() {
            return autoDelete;
        }

        public void setAutoDelete(boolean autoDelete) {
            this.autoDelete = autoDelete;
        }

        public QueueType getQueueType() {
            return queueType;
        }

        public void setQueueType(QueueType queueType) {
            this.queueType = queueType;
        }

        public SerializationFormat getSerialization() {
            return serialization;
        }

        public void setSerialization(SerializationFormat serialization) {
            this.serialization = serialization;
        }

        public Class<?> getPayloadType() {
            return payloadType;
        }

        public void setPayloadType(Class<?> payloadType) {
            this.payloadType = payloadType;
        }

        public boolean isDlqEnabled() {
            return dlqEnabled;
        }

        public void setDlqEnabled(boolean dlqEnabled) {
            this.dlqEnabled = dlqEnabled;
        }

        public String getDlxName() {
            return dlxName;
        }

        public void setDlxName(String dlxName) {
            this.dlxName = dlxName;
        }

        public String getDlqName() {
            return dlqName;
        }

        public void setDlqName(String dlqName) {
            this.dlqName = dlqName;
        }

        public String getDlqRoutingKey() {
            return dlqRoutingKey;
        }

        public void setDlqRoutingKey(String dlqRoutingKey) {
            this.dlqRoutingKey = dlqRoutingKey;
        }

        public boolean isRetryEnabled() {
            return retryEnabled;
        }

        public void setRetryEnabled(boolean retryEnabled) {
            this.retryEnabled = retryEnabled;
        }

        public String getRetryQueueName() {
            return retryQueueName;
        }

        public void setRetryQueueName(String retryQueueName) {
            this.retryQueueName = retryQueueName;
        }

        public Map<String, Object> getArguments() {
            return arguments;
        }

        public void setArguments(Map<String, Object> arguments) {
            this.arguments = arguments;
        }
    }

    public static class ProducerProperties {
        private boolean enabled = true;
        private String defaultExchange = "";
        private boolean publisherConfirms = true;
        private boolean publisherReturns = true;
        private boolean mandatory = true;
        private Duration sendTimeout = Duration.ofSeconds(30);
        private SerializationFormat serialization = SerializationFormat.JSON;
        private boolean addTypeHeaders = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getDefaultExchange() {
            return defaultExchange;
        }

        public void setDefaultExchange(String defaultExchange) {
            this.defaultExchange = defaultExchange;
        }

        public boolean isPublisherConfirms() {
            return publisherConfirms;
        }

        public void setPublisherConfirms(boolean publisherConfirms) {
            this.publisherConfirms = publisherConfirms;
        }

        public boolean isPublisherReturns() {
            return publisherReturns;
        }

        public void setPublisherReturns(boolean publisherReturns) {
            this.publisherReturns = publisherReturns;
        }

        public boolean isMandatory() {
            return mandatory;
        }

        public void setMandatory(boolean mandatory) {
            this.mandatory = mandatory;
        }

        public Duration getSendTimeout() {
            return sendTimeout;
        }

        public void setSendTimeout(Duration sendTimeout) {
            this.sendTimeout = sendTimeout;
        }

        public SerializationFormat getSerialization() {
            return serialization;
        }

        public void setSerialization(SerializationFormat serialization) {
            this.serialization = serialization;
        }

        public boolean isAddTypeHeaders() {
            return addTypeHeaders;
        }

        public void setAddTypeHeaders(boolean addTypeHeaders) {
            this.addTypeHeaders = addTypeHeaders;
        }
    }

    public static class ConsumerProperties {
        private final RetryProperties retry = new RetryProperties();
        private final DlqProperties dlq = new DlqProperties();
        private boolean enabled = true;
        private AcknowledgeMode acknowledgeMode = AcknowledgeMode.AUTO;
        private int concurrency = 3;
        private int prefetchCount = 10;
        private int batchSize = 50;
        private Duration asyncHandlerTimeout = Duration.ofSeconds(60);
        private SerializationFormat deserialization = SerializationFormat.JSON;
        private List<String> trustedPackages = new ArrayList<>(List.of("*"));

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public AcknowledgeMode getAcknowledgeMode() {
            return acknowledgeMode;
        }

        public void setAcknowledgeMode(AcknowledgeMode acknowledgeMode) {
            this.acknowledgeMode = acknowledgeMode;
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public int getPrefetchCount() {
            return prefetchCount;
        }

        public void setPrefetchCount(int prefetchCount) {
            this.prefetchCount = prefetchCount;
        }

        public int getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        public Duration getAsyncHandlerTimeout() {
            return asyncHandlerTimeout;
        }

        public void setAsyncHandlerTimeout(Duration asyncHandlerTimeout) {
            this.asyncHandlerTimeout = asyncHandlerTimeout;
        }

        public SerializationFormat getDeserialization() {
            return deserialization;
        }

        public void setDeserialization(SerializationFormat deserialization) {
            this.deserialization = deserialization;
        }

        public List<String> getTrustedPackages() {
            return trustedPackages;
        }

        public void setTrustedPackages(List<String> trustedPackages) {
            this.trustedPackages = trustedPackages;
        }

        public RetryProperties getRetry() {
            return retry;
        }

        public DlqProperties getDlq() {
            return dlq;
        }
    }

    public static class RetryProperties {
        private final BackoffProperties backoff = new BackoffProperties();
        private boolean enabled = true;
        private RetryMode mode = RetryMode.NON_BLOCKING;
        private int maxAttempts = 3;
        private String exchangeName = "rabbitmq.starter.retry";
        private String suffix = ".retry";
        private List<Class<? extends Exception>> nonRetryableExceptions = new ArrayList<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public RetryMode getMode() {
            return mode;
        }

        public void setMode(RetryMode mode) {
            this.mode = mode;
        }

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public String getExchangeName() {
            return exchangeName;
        }

        public void setExchangeName(String exchangeName) {
            this.exchangeName = exchangeName;
        }

        public String getSuffix() {
            return suffix;
        }

        public void setSuffix(String suffix) {
            this.suffix = suffix;
        }

        public BackoffProperties getBackoff() {
            return backoff;
        }

        public List<Class<? extends Exception>> getNonRetryableExceptions() {
            return nonRetryableExceptions;
        }

        public void setNonRetryableExceptions(List<Class<? extends Exception>> nonRetryableExceptions) {
            this.nonRetryableExceptions = nonRetryableExceptions;
        }
    }

    public static class BackoffProperties {
        private DefaultBackOffFactory.Strategy strategy = DefaultBackOffFactory.Strategy.EXPONENTIAL;
        private Duration initialInterval = Duration.ofSeconds(1);
        private double multiplier = 2.0;
        private Duration maxInterval = Duration.ofSeconds(30);
        private double jitter = 0.1;

        public DefaultBackOffFactory.Strategy getStrategy() {
            return strategy;
        }

        public void setStrategy(DefaultBackOffFactory.Strategy strategy) {
            this.strategy = strategy;
        }

        public Duration getInitialInterval() {
            return initialInterval;
        }

        public void setInitialInterval(Duration initialInterval) {
            this.initialInterval = initialInterval;
        }

        public double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(double multiplier) {
            this.multiplier = multiplier;
        }

        public Duration getMaxInterval() {
            return maxInterval;
        }

        public void setMaxInterval(Duration maxInterval) {
            this.maxInterval = maxInterval;
        }

        public double getJitter() {
            return jitter;
        }

        public void setJitter(double jitter) {
            this.jitter = jitter;
        }
    }

    public static class DlqProperties {
        private boolean enabled = true;
        private String exchangeName = "rabbitmq.starter.dlx";
        private String suffix = ".dlq";
        private boolean includeExceptionHeaders = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getExchangeName() {
            return exchangeName;
        }

        public void setExchangeName(String exchangeName) {
            this.exchangeName = exchangeName;
        }

        public String getSuffix() {
            return suffix;
        }

        public void setSuffix(String suffix) {
            this.suffix = suffix;
        }

        public boolean isIncludeExceptionHeaders() {
            return includeExceptionHeaders;
        }

        public void setIncludeExceptionHeaders(boolean includeExceptionHeaders) {
            this.includeExceptionHeaders = includeExceptionHeaders;
        }
    }
}
