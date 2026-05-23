package com.jk.kafka.orderapi.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * order-api owns only the topics IT produces to.
 *
 * orders.v1 — the single output topic of this service.
 *
 * DLT topics and result topics (inventory-reserved.v1, inventory-failed.v1)
 * are declared by inventory-consumer, which produces them.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    @Value("${kafka.topics.orders-partitions}")
    private int ordersPartitions;

    @Value("${kafka.topics.orders-replicas}")
    private short ordersReplicas;

    /**
     * orders.v1
     *
     * - partitions = 3 -> 3 consumer threads can process in parallel
     * - replicas = 1 -> change to 3 in production (RF=3 tolerates 2 broker failures)
     * - retention = 7d -> messages stay available for replay / late consumers
     *
     * Partition key = orderId (set in OrderEventPublisher).
     * This guarantees all events for the same order land on the same partition
     * and are therefore processed in order.
     */
    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(ordersTopic)
                .partitions(ordersPartitions)
                .replicas(ordersReplicas)
                .config(TopicConfig.RETENTION_MS_CONFIG, "604800000")       // 7 days
                .config(TopicConfig.CLEANUP_POLICY_CONFIG,
                        TopicConfig.CLEANUP_POLICY_DELETE)                  // time-based deletion
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1")       // set to "2" in prod
                .build();
    }
}
