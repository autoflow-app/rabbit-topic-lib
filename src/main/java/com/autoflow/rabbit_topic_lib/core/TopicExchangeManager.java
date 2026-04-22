package com.autoflow.rabbit_topic_lib.core;

import com.autoflow.rabbit_topic_lib.model.TopicBinding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.core.RabbitAdmin;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class TopicExchangeManager {

    private final RabbitAdmin rabbitAdmin;
    private final Set<String> declaredExchanges = ConcurrentHashMap.newKeySet();
    private final Set<String> declaredBindings = ConcurrentHashMap.newKeySet();

    public TopicExchangeManager(RabbitAdmin rabbitAdmin) {
        this.rabbitAdmin = rabbitAdmin;
    }

    public void declareExchange(String exchangeName) {
        if (declaredExchanges.add(exchangeName)) {
            rabbitAdmin.declareExchange(new TopicExchange(exchangeName, true, false));
        }
    }

    public void declareBinding(TopicBinding binding) {
        String key = binding.exchange() + "|" + binding.routingKey() + "|" + binding.queueName();
        if (!declaredBindings.add(key)) {
            return;
        }

        TopicExchange exchange = new TopicExchange(binding.exchange(), true, false);
        rabbitAdmin.declareExchange(exchange);
        declaredExchanges.add(binding.exchange());

        Queue errorQueue = QueueBuilder.durable(binding.dlqName()).build();
        rabbitAdmin.declareQueue(errorQueue);
        rabbitAdmin.declareBinding(
                BindingBuilder.bind(errorQueue).to(exchange).with(binding.dlqName()));

        Queue mainQueue = QueueBuilder.durable(binding.queueName())
                .withArgument("x-dead-letter-exchange", binding.dlxName())
                .withArgument("x-dead-letter-routing-key", binding.dlqName())
                .build();
        rabbitAdmin.declareQueue(mainQueue);
        rabbitAdmin.declareBinding(
                BindingBuilder.bind(mainQueue).to(exchange).with(binding.routingKey()));
    }
}
