package com.autoflow.rabbit_topic_lib;

import com.autoflow.rabbit_topic_lib.core.TopicConsumer;
import com.autoflow.rabbit_topic_lib.core.TopicExchangeManager;
import com.autoflow.rabbit_topic_lib.core.TopicPublisher;
import com.autoflow.rabbit_topic_lib.model.TopicBinding;
import com.autoflow.rabbit_topic_lib.autoconfigure.RabbitTopicProperties;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end test — requires a live RabbitMQ on localhost:5672.
 * Run manually or inside a Docker Compose / Testcontainers environment.
 */
@Disabled("Requires a live RabbitMQ broker")
class PublisherConsumerIntegrationTest {

    @Test
    void publishAndConsume_messageReachesHandler() throws Exception {
        CachingConnectionFactory factory = new CachingConnectionFactory("localhost", 5672);
        RabbitAdmin admin = new RabbitAdmin(factory);
        RabbitTemplate template = new RabbitTemplate(factory);
        ObjectMapper mapper = new ObjectMapper();

        TopicExchangeManager exchangeManager = new TopicExchangeManager(admin);
        TopicPublisher publisher = new TopicPublisher(template, exchangeManager, mapper);

        RabbitTopicProperties props = new RabbitTopicProperties();
        TopicConsumer consumer = new TopicConsumer(factory, exchangeManager, props, mapper);

        // exchange="order", routingKey="event.order.create.order", consumed by "store"
        // → queue: store.event.order.create.order
        // → error: store.event.order.create.order.error
        TopicBinding binding = TopicBinding.of("order", "event.order.create.order", "store");

        CountDownLatch latch = new CountDownLatch(1);
        String[] received = new String[1];

        SimpleMessageListenerContainer container = consumer.consume(
                binding,
                OrderEvent.class,
                event -> {
                    received[0] = event.orderId();
                    latch.countDown();
                });

        try {
            publisher.publish("order", "event.order.create.order", new OrderEvent("order-42"));
            boolean messageReceived = latch.await(5, TimeUnit.SECONDS);
            assertThat(messageReceived).isTrue();
            assertThat(received[0]).isEqualTo("order-42");
        } finally {
            container.stop();
            factory.destroy();
        }
    }

    record OrderEvent(String orderId) {}
}
