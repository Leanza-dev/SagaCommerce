package com.leanza.sagacommerce.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

    public static final String TOPIC_ORDER_CREATED = "order-created";
    public static final String TOPIC_PAYMENT_PROCESSED = "payment-processed";
    public static final String TOPIC_PAYMENT_FAILED = "payment-failed";
    public static final String TOPIC_PAYMENT_REFUND = "payment-refund";
    public static final String TOPIC_INVENTORY_DEDUCTED = "inventory-deducted";
    public static final String TOPIC_INVENTORY_FAILED = "inventory-failed";

    @Bean
    public NewTopic orderCreatedTopic() {
        return TopicBuilder.name(TOPIC_ORDER_CREATED).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic paymentProcessedTopic() {
        return TopicBuilder.name(TOPIC_PAYMENT_PROCESSED).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic paymentFailedTopic() {
        return TopicBuilder.name(TOPIC_PAYMENT_FAILED).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic paymentRefundTopic() {
        return TopicBuilder.name(TOPIC_PAYMENT_REFUND).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryDeductedTopic() {
        return TopicBuilder.name(TOPIC_INVENTORY_DEDUCTED).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryFailedTopic() {
        return TopicBuilder.name(TOPIC_INVENTORY_FAILED).partitions(1).replicas(1).build();
    }
}
