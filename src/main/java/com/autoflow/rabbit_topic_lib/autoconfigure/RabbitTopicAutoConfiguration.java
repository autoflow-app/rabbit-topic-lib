package com.autoflow.rabbit_topic_lib.autoconfigure;

import com.autoflow.rabbit_topic_lib.core.TopicConsumer;
import com.autoflow.rabbit_topic_lib.core.TopicExchangeManager;
import com.autoflow.rabbit_topic_lib.core.TopicPublisher;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@AutoConfiguration(afterName = {
        "org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration",
        "org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration"
})
@EnableConfigurationProperties(RabbitTopicProperties.class)
public class RabbitTopicAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(ConnectionFactory.class)
    public ConnectionFactory rabbitTopicConnectionFactory(RabbitTopicProperties props) {
        CachingConnectionFactory factory = new CachingConnectionFactory(props.getHost(), props.getPort());
        factory.setUsername(props.getUsername());
        factory.setPassword(props.getPassword());
        return factory;
    }

    @Bean
    @ConditionalOnMissingBean(RabbitAdmin.class)
    public RabbitAdmin rabbitAdmin(ConnectionFactory connectionFactory) {
        return new RabbitAdmin(connectionFactory);
    }

    @Bean
    @ConditionalOnMissingBean(RabbitTemplate.class)
    public RabbitTemplate rabbitTemplate(ConnectionFactory connectionFactory) {
        return new RabbitTemplate(connectionFactory);
    }

    @Bean
    @ConditionalOnMissingBean(ObjectMapper.class)
    public ObjectMapper objectMapper() {
        return new ObjectMapper();
    }

    @Bean
    public TopicExchangeManager topicExchangeManager(RabbitAdmin rabbitAdmin) {
        return new TopicExchangeManager(rabbitAdmin);
    }

    @Bean
    public TopicPublisher topicPublisher(RabbitTemplate rabbitTemplate,
                                         TopicExchangeManager exchangeManager,
                                         ObjectMapper objectMapper) {
        return new TopicPublisher(rabbitTemplate, exchangeManager, objectMapper);
    }

    @Bean
    public TopicConsumer topicConsumer(ConnectionFactory connectionFactory,
                                       TopicExchangeManager exchangeManager,
                                       RabbitTopicProperties properties,
                                       ObjectMapper objectMapper) {
        return new TopicConsumer(connectionFactory, exchangeManager, properties, objectMapper);
    }
}
