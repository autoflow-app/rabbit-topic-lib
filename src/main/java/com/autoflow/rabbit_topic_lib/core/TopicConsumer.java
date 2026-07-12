package com.autoflow.rabbit_topic_lib.core;

import com.autoflow.rabbit_topic_lib.autoconfigure.RabbitTopicProperties;
import com.autoflow.rabbit_topic_lib.model.TopicBinding;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.retry.interceptor.RetryInterceptorBuilder;
import org.springframework.retry.interceptor.RetryOperationsInterceptor;

import java.util.function.Consumer;

public class TopicConsumer {

    private final ConnectionFactory connectionFactory;
    private final TopicExchangeManager exchangeManager;
    private final RabbitTopicProperties properties;
    private final ObjectMapper objectMapper;

    public TopicConsumer(ConnectionFactory connectionFactory,
                         TopicExchangeManager exchangeManager,
                         RabbitTopicProperties properties,
                         ObjectMapper objectMapper) {
        this.connectionFactory = connectionFactory;
        this.exchangeManager = exchangeManager;
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    public <T> SimpleMessageListenerContainer consume(TopicBinding binding,
                                                      Class<T> messageType,
                                                      Consumer<T> handler) {
        exchangeManager.declareBinding(binding);

        RetryOperationsInterceptor retryInterceptor = RetryInterceptorBuilder.stateless()
                .maxAttempts(properties.getRetryMaxAttempts())
                .backOffOptions(
                        properties.getRetryInitialIntervalMs(),
                        properties.getRetryMultiplier(),
                        properties.getRetryMaxIntervalMs())
                .recoverer((args, cause) -> {
                    throw new AmqpRejectAndDontRequeueException("Retries exhausted", cause);
                })
                .build();

        SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(connectionFactory);
        container.setQueueNames(binding.queueName());
        container.setAcknowledgeMode(AcknowledgeMode.AUTO);
        container.setDefaultRequeueRejected(false);
        container.setConcurrentConsumers(properties.getConcurrentConsumers());
        container.setAdviceChain(retryInterceptor);
        container.setMessageListener(message -> {
            T payload;
            try {
                payload = objectMapper.readValue(message.getBody(), messageType);
            } catch (Exception e) {
                throw new AmqpRejectAndDontRequeueException(
                        "Cannot deserialize message to " + messageType.getSimpleName(), e);
            }
            handler.accept(payload);
        });

        container.start();
        return container;
    }

    public <T> SimpleMessageListenerContainer listen(String queueName,
                                                     Class<T> messageType,
                                                     Consumer<T> handler) {
        SimpleMessageListenerContainer container = new SimpleMessageListenerContainer(connectionFactory);
        container.setQueueNames(queueName);
        container.setAcknowledgeMode(AcknowledgeMode.AUTO);
        container.setDefaultRequeueRejected(false);
        container.setMessageListener(message -> {
            try {
                T payload = objectMapper.readValue(message.getBody(), messageType);
                handler.accept(payload);
            } catch (Exception e) {
                throw new AmqpRejectAndDontRequeueException(
                        "Cannot deserialize message to " + messageType.getSimpleName(), e);
            }
        });
        container.start();
        return container;
    }
}
