package com.autoflow.rabbit_topic_lib.model;

public record TopicBinding(String exchange, String routingKey, String queueName) {

    public static TopicBinding of(String publisherService, String routingKey, String consumingService) {
        return new TopicBinding(publisherService, routingKey, consumingService + "." + routingKey);
    }

    public String dlxName() {
        return exchange;
    }

    public String dlqName() {
        return queueName + ".error";
    }
}
