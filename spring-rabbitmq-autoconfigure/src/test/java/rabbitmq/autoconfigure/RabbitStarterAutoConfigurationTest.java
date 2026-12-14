package rabbitmq.autoconfigure;

import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.config.StatelessRetryOperationsInterceptor;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.retry.MessageRecoverer;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.core.task.VirtualThreadTaskExecutor;
import rabbitmq.autoconfigure.configuration.RabbitConsumerAutoConfiguration;
import rabbitmq.autoconfigure.configuration.RabbitCoreAutoConfiguration;
import rabbitmq.autoconfigure.configuration.RabbitProducerAutoConfiguration;
import rabbitmq.consumer.error.NonBlockingRetryInterceptor;
import rabbitmq.consumer.error.RabbitErrorHandlerFactory;
import rabbitmq.consumer.listener.QueueHandlerRegistrar;
import rabbitmq.consumer.listener.RabbitMessageConsumer;
import rabbitmq.consumer.retry.DlqReprocessor;
import rabbitmq.core.client.RabbitClient;
import rabbitmq.core.topology.QueueCatalog;
import rabbitmq.producer.MessageProducer;

import static org.assertj.core.api.Assertions.assertThat;

class RabbitStarterAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    RabbitCoreAutoConfiguration.class,
                    RabbitProducerAutoConfiguration.class,
                    RabbitConsumerAutoConfiguration.class
            ));

    @Test
    void enabledByDefaultWithZeroYamlConfiguration() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(ConnectionFactory.class);
            assertThat(context).hasSingleBean(AmqpAdmin.class);
            assertThat(context).hasSingleBean(QueueCatalog.class);
            assertThat(context).hasSingleBean(MessageProducer.class);
            assertThat(context).hasSingleBean(RabbitMessageConsumer.class);
            assertThat(context).hasSingleBean(RabbitClient.class);
            assertThat(context).hasSingleBean(RabbitTemplate.class);
            assertThat(context).hasSingleBean(SimpleRabbitListenerContainerFactory.class);
            assertThat(context).hasSingleBean(RabbitErrorHandlerFactory.class);
            assertThat(context).hasSingleBean(MessageRecoverer.class);
            assertThat(context).hasSingleBean(DlqReprocessor.class);
            assertThat(context).hasSingleBean(QueueHandlerRegistrar.class);
            assertThat(context.getBean("rabbitErrorAdvice", MethodInterceptor.class))
                    .isInstanceOf(NonBlockingRetryInterceptor.class);
            assertThat(context.getBean("rabbitVirtualThreadExecutor", AsyncTaskExecutor.class))
                    .isInstanceOf(VirtualThreadTaskExecutor.class);

            CachingConnectionFactory cf = context.getBean(CachingConnectionFactory.class);
            assertThat(cf.getHost()).isEqualTo("localhost");
            assertThat(cf.getPort()).isEqualTo(5672);
            assertThat(cf.isPublisherConfirms()).isTrue();
            assertThat(cf.isPublisherReturns()).isTrue();
        });
    }

    @Test
    void disabledWhenExplicitlySetToFalse() {
        contextRunner
                .withPropertyValues("rabbitmq.starter.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(QueueCatalog.class);
                    assertThat(context).doesNotHaveBean(MessageProducer.class);
                    assertThat(context).doesNotHaveBean(RabbitMessageConsumer.class);
                    assertThat(context).doesNotHaveBean(RabbitClient.class);
                    assertThat(context).doesNotHaveBean(QueueHandlerRegistrar.class);
                });
    }

    @Test
    void supportsBlockingRetryModeAndQueuePropertiesAndIndependentProducerDisable() {
        contextRunner.withPropertyValues(
                        "rabbitmq.starter.host=broker.internal",
                        "rabbitmq.starter.port=5673",
                        "rabbitmq.starter.producer.enabled=false",
                        "rabbitmq.starter.consumer.retry.mode=BLOCKING",
                        "rabbitmq.starter.queues.orders.name=orders.events",
                        "rabbitmq.starter.queues.orders.exchange=orders.ex"
                )
                .run(context -> {
                    assertThat(context).doesNotHaveBean(MessageProducer.class);
                    assertThat(context).hasSingleBean(RabbitMessageConsumer.class);
                    assertThat(context).hasSingleBean(RabbitTemplate.class);
                    assertThat(context).hasSingleBean(RabbitClient.class);
                    assertThat(context.getBean("rabbitErrorAdvice", MethodInterceptor.class))
                            .isInstanceOf(StatelessRetryOperationsInterceptor.class);

                    CachingConnectionFactory cf = context.getBean(CachingConnectionFactory.class);
                    assertThat(cf.getHost()).isEqualTo("broker.internal");
                    assertThat(cf.getPort()).isEqualTo(5673);

                    Declarables declarables = context.getBean("starterRabbitDeclarables", Declarables.class);
                    assertThat(declarables.getDeclarables()).isNotEmpty();
                });
    }
}
