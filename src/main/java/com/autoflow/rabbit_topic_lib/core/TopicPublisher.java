package com.autoflow.rabbit_topic_lib.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

public class TopicPublisher {

    private final RabbitTemplate rabbitTemplate;
    private final TopicExchangeManager exchangeManager;
    private final ObjectMapper objectMapper;

    public TopicPublisher(RabbitTemplate rabbitTemplate,
                          TopicExchangeManager exchangeManager,
                          ObjectMapper objectMapper) {
        this.rabbitTemplate = rabbitTemplate;
        this.exchangeManager = exchangeManager;
        this.objectMapper = objectMapper;
    }

    public void publish(String exchange, String routingKey, Object body) {
        exchangeManager.declareExchange(exchange);
        try {
            byte[] json = objectMapper.writeValueAsBytes(body);
            rabbitTemplate.convertAndSend(exchange, routingKey, json);
        } catch (AmqpException e) {
            throw e;
        } catch (Exception e) {
            throw new AmqpException(
                    "Failed to publish message to exchange=" + exchange + " routingKey=" + routingKey, e);
        }
    }
}
