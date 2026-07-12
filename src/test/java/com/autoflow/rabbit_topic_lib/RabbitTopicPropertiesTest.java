package com.autoflow.rabbit_topic_lib;

import com.autoflow.rabbit_topic_lib.autoconfigure.RabbitTopicProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RabbitTopicPropertiesTest {

    @Test
    void concurrentConsumers_defaultsToTwo() {
        assertThat(new RabbitTopicProperties().getConcurrentConsumers()).isEqualTo(2);
    }

    @Test
    void concurrentConsumers_isConfigurable() {
        RabbitTopicProperties props = new RabbitTopicProperties();
        props.setConcurrentConsumers(4);
        assertThat(props.getConcurrentConsumers()).isEqualTo(4);
    }
}
