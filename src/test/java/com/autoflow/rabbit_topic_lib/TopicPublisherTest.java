package com.autoflow.rabbit_topic_lib;

import com.autoflow.rabbit_topic_lib.core.TopicExchangeManager;
import com.autoflow.rabbit_topic_lib.core.TopicPublisher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import com.fasterxml.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class TopicPublisherTest {

    @Mock RabbitTemplate rabbitTemplate;
    @Mock TopicExchangeManager exchangeManager;

    TopicPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new TopicPublisher(rabbitTemplate, exchangeManager, new ObjectMapper());
    }

    @Test
    void publish_declaresExchangeAndSendsJsonBytes() throws Exception {
        record OrderCreated(String orderId) {}

        publisher.publish("orders", "orders.created", new OrderCreated("abc-123"));

        verify(exchangeManager).declareExchange("orders");

        ArgumentCaptor<Object> bodyCaptor = ArgumentCaptor.forClass(Object.class);
        verify(rabbitTemplate).convertAndSend(
                org.mockito.ArgumentMatchers.eq("orders"),
                org.mockito.ArgumentMatchers.eq("orders.created"),
                bodyCaptor.capture());

        byte[] sentBytes = (byte[]) bodyCaptor.getValue();
        String json = new String(sentBytes);
        assertThat(json).contains("abc-123");
    }
}
