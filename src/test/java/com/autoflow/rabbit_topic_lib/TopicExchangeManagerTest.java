package com.autoflow.rabbit_topic_lib;

import com.autoflow.rabbit_topic_lib.core.TopicExchangeManager;
import com.autoflow.rabbit_topic_lib.model.TopicBinding;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.core.RabbitAdmin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TopicExchangeManagerTest {

    @Mock
    RabbitAdmin rabbitAdmin;

    TopicExchangeManager manager;

    @BeforeEach
    void setUp() {
        manager = new TopicExchangeManager(rabbitAdmin);
    }

    @Test
    void declareBinding_createsOneExchangeMainQueueAndErrorQueue() {
        // order publishes, store consumes
        TopicBinding binding = TopicBinding.of("order", "event.order.update.order", "store");

        manager.declareBinding(binding);

        // Single exchange — the main exchange also acts as the DLX
        ArgumentCaptor<Exchange> exchangeCaptor = ArgumentCaptor.forClass(Exchange.class);
        verify(rabbitAdmin, times(1)).declareExchange(exchangeCaptor.capture());
        assertThat(exchangeCaptor.getValue().getName()).isEqualTo("order");

        // Two queues: main + error
        ArgumentCaptor<Queue> queueCaptor = ArgumentCaptor.forClass(Queue.class);
        verify(rabbitAdmin, times(2)).declareQueue(queueCaptor.capture());
        assertThat(queueCaptor.getAllValues())
                .extracting(Queue::getName)
                .containsExactlyInAnyOrder(
                        "store.event.order.update.order",
                        "store.event.order.update.order.error");

        // Main queue must point dead-letters back to the same exchange via a
        // specific routing key so they land only in the error queue.
        Queue mainQueue = queueCaptor.getAllValues().stream()
                .filter(q -> q.getName().equals("store.event.order.update.order"))
                .findFirst().orElseThrow();
        assertThat(mainQueue.getArguments())
                .containsEntry("x-dead-letter-exchange", "order")
                .containsEntry("x-dead-letter-routing-key", "store.event.order.update.order.error");
    }

    @Test
    void declareBinding_isIdempotent() {
        TopicBinding binding = TopicBinding.of("order", "event.order.update.order", "store");

        manager.declareBinding(binding);
        manager.declareBinding(binding);   // second call must be a no-op

        verify(rabbitAdmin, times(1)).declareExchange(any());
        verify(rabbitAdmin, times(2)).declareQueue(any());
    }

    @Test
    void declareExchange_onlyDeclaredOnce() {
        manager.declareExchange("payments");
        manager.declareExchange("payments");

        verify(rabbitAdmin, times(1)).declareExchange(any());
    }

    @Test
    void topicBinding_factoryDerivesQueueAndErrorNames() {
        TopicBinding binding = TopicBinding.of("order", "event.order.update.order", "store");

        assertThat(binding.exchange()).isEqualTo("order");
        assertThat(binding.routingKey()).isEqualTo("event.order.update.order");
        assertThat(binding.queueName()).isEqualTo("store.event.order.update.order");
        assertThat(binding.dlxName()).isEqualTo("order");   // same as exchange — no separate DLX
        assertThat(binding.dlqName()).isEqualTo("store.event.order.update.order.error");
    }
}
