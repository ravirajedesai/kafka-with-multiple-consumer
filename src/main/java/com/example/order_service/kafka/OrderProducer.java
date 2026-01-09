package com.example.order_service.kafka;

import com.example.base_domains.dto.OrderEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

@Service
public class OrderProducer {

    private static final Logger LOGGER=
            LoggerFactory.getLogger(OrderProducer.class);

    private final String topicName;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    public OrderProducer(@Value("${spring.kafka.topic.name}")String topicName, KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.topicName = topicName;
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(OrderEvent event){
        LOGGER.info("Order Event {}",event);
        Message<OrderEvent>message= MessageBuilder
                .withPayload(event)
                .setHeader(KafkaHeaders.TOPIC,topicName)
                .build();
        kafkaTemplate.send(message);

    }
}
