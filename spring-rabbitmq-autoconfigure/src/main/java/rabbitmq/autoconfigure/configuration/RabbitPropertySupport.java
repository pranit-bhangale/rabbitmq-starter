package rabbitmq.autoconfigure.configuration;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.core.env.Environment;
import rabbitmq.autoconfigure.properties.RabbitProperties;

/**
 * Shared resolution helpers for RabbitMQ connection properties, client ID, and SSL bundles.
 */
final class RabbitPropertySupport {

    private static final String DEFAULT_HOST = "localhost";
    private static final int DEFAULT_PORT = 5672;
    private static final String DEFAULT_USERNAME = "guest";
    private static final String DEFAULT_PASSWORD = "guest";
    private static final String DEFAULT_VHOST = "/";
    private static final String DEFAULT_CLIENT_ID = "rabbitmq-starter-client";

    private RabbitPropertySupport() {
    }

    static String resolveHost(RabbitProperties properties, Environment environment) {
        if (hasText(environment.getProperty("rabbitmq.starter.host"))) {
            return properties.getHost();
        }
        String springHost = environment.getProperty("spring.rabbitmq.host");
        if (hasText(springHost)) return springHost;
        return hasText(properties.getHost()) ? properties.getHost() : DEFAULT_HOST;
    }

    static int resolvePort(RabbitProperties properties, Environment environment) {
        if (hasText(environment.getProperty("rabbitmq.starter.port"))) {
            return properties.getPort();
        }
        Integer springPort = environment.getProperty("spring.rabbitmq.port", Integer.class);
        if (springPort != null && springPort > 0) return springPort;
        return properties.getPort() > 0 ? properties.getPort() : DEFAULT_PORT;
    }

    static @Nullable String resolveAddresses(RabbitProperties properties, Environment environment) {
        if (hasText(properties.getAddresses())) return properties.getAddresses();
        String springAddresses = environment.getProperty("spring.rabbitmq.addresses");
        return hasText(springAddresses) ? springAddresses : null;
    }

    static String resolveUsername(RabbitProperties properties, Environment environment) {
        if (hasText(environment.getProperty("rabbitmq.starter.username"))) {
            return properties.getUsername();
        }
        String springUser = environment.getProperty("spring.rabbitmq.username");
        if (hasText(springUser)) return springUser;
        return hasText(properties.getUsername()) ? properties.getUsername() : DEFAULT_USERNAME;
    }

    static String resolvePassword(RabbitProperties properties, Environment environment) {
        if (hasText(environment.getProperty("rabbitmq.starter.password"))) {
            return properties.getPassword();
        }
        String springPass = environment.getProperty("spring.rabbitmq.password");
        if (hasText(springPass)) return springPass;
        return properties.getPassword() != null ? properties.getPassword() : DEFAULT_PASSWORD;
    }

    static String resolveVirtualHost(RabbitProperties properties, Environment environment) {
        if (hasText(environment.getProperty("rabbitmq.starter.virtual-host"))) {
            return properties.getVirtualHost();
        }
        String springVhost = environment.getProperty("spring.rabbitmq.virtual-host");
        if (hasText(springVhost)) return springVhost;
        return hasText(properties.getVirtualHost()) ? properties.getVirtualHost() : DEFAULT_VHOST;
    }

    static String resolveClientId(RabbitProperties properties, Environment environment) {
        if (hasText(properties.getClientId())) return properties.getClientId();
        String appName = environment.getProperty("spring.application.name");
        if (hasText(appName)) return appName;
        return DEFAULT_CLIENT_ID;
    }

    static void applySsl(
            com.rabbitmq.client.ConnectionFactory rabbitCf,
            RabbitProperties properties,
            Environment environment,
            @Nullable SslBundles sslBundles
    ) {
        RabbitProperties.SslProperties ssl = properties.getSsl();
        String bundleName = hasText(ssl.getBundle())
                ? ssl.getBundle() : environment.getProperty("spring.rabbitmq.ssl.bundle");
        if (hasText(bundleName)) {
            if (sslBundles == null) {
                throw new IllegalStateException("SSL bundle '" + bundleName + "' configured, but no SslBundles bean is available");
            }
            SslBundle bundle = sslBundles.getBundle(bundleName);
            rabbitCf.useSslProtocol(bundle.createSslContext());
            return;
        }
        boolean sslEnabled = ssl.isEnabled()
                || Boolean.TRUE.equals(environment.getProperty("spring.rabbitmq.ssl.enabled", Boolean.class));
        if (sslEnabled) {
            try {
                rabbitCf.useSslProtocol();
            } catch (Exception ex) {
                throw new IllegalStateException("Failed to initialize RabbitMQ SSL protocol", ex);
            }
        }
    }

    static boolean hasText(@Nullable String value) {
        return value != null && !value.isBlank();
    }
}
