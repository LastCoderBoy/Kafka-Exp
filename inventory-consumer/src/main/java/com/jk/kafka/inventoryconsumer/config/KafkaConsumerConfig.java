package com.jk.kafka.inventoryconsumer.config;

import com.jk.kafka.inventoryconsumer.exception.InsufficientStockException;
import com.jk.kafka.inventoryconsumer.exception.ResourceNotFoundException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

@Configuration
public class KafkaConsumerConfig {

    @Value("${kafka.topics.inventory-reserved}")
    private String inventoryReservedTopic;

    @Value("${kafka.topics.inventory-failed}")
    private String inventoryFailedTopic;

    @Value("${kafka.topics.orders-dlt}")
    private String ordersDltTopic;

    @Value("${kafka.topics.result-partitions}")
    private int resultPartitions;

    @Value("${kafka.topics.result-replicas}")   // use 3 in production
    private short resultReplicas;



    // ══════════════════════════════════════════════════════════════════════════
    //     Rule: the service that PRODUCES to a topic declares it (which is order-api in our case)
    //
    //     inventory-consumer produces:
    //       * inventory-reserved.v1   (business success)
    //       * inventory-failed.v1     (business failure -> insufficient stock)
    //       * orders.v1.DLT           (technical failure -> after all retries exhausted)
    // ══════════════════════════════════════════════════════════════════════════

    /**
     * inventory-reserved.v1
     *
     * Published when inventory is successfully reserved.
     * Downstream: payment-service (future) will consume this.
     * Key = orderId -> ordering guaranteed per order.
     */
    @Bean
    public NewTopic inventoryReservedTopic() {
        return TopicBuilder.name(inventoryReservedTopic)
                .partitions(resultPartitions)
                .replicas(resultReplicas)
                .config(TopicConfig.RETENTION_MS_CONFIG, "604800000")    // 7 days
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1")    // set to "2" in prod
                .build();
    }

    /**
     * inventory-failed.v1
     *
     * Published when stock is insufficient (BUSINESS failure, not a bug).
     * Downstream: order-api can consume this to mark the order CANCELLED.
     * Key = orderId -> ordering guaranteed per order.
     *
     * IMPORTANT: This is NOT the DLT.
     *   - inventory-failed.v1 = expected outcome, handled by the saga
     *   - orders.v1.DLT = unexpected technical error, needs ops attention
     */
    @Bean
    public NewTopic inventoryFailedTopic() {
        return TopicBuilder.name(inventoryFailedTopic)
                .partitions(resultPartitions)
                .replicas(resultReplicas)
                .config(TopicConfig.RETENTION_MS_CONFIG, "604800000")
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1")
                .build();
    }

    /**
     * orders.v1.DLT - Dead Letter Topic
     *
     * Messages land here only after ALL retry attempts are exhausted
     * due to a TECHNICAL error (DB down, NPE, network timeout, so on).
     *
     * Why 1 partition?
     *   DLT volume is very low (only broken messages). Ordering doesn't
     *   matter - ops team reads them manually for investigation.
     *
     * Why longer retention (30 days)?
     *   Gives ops time to fix the bug and replay messages back to orders.v1.
     */
    @Bean
    public NewTopic ordersDltTopic() {
        return TopicBuilder.name(ordersDltTopic)
                .partitions(1)
                .replicas(resultReplicas)
                .config(TopicConfig.RETENTION_MS_CONFIG, "2592000000")  // 30 days
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .build();
    }


    // ══════════════════════════════════════════════════════════════════════════
    //  LISTENER CONTAINER FACTORY
    //
    //  Spring Boot auto-creates a ConsumerFactory from application.yml.
    //  We inject it here and layer our error handler on top.
    //
    //  We do NOT redeclare serializers, group-id, bootstrap-servers, etc.
    //  here, those are already in the auto-configured ConsumerFactory.
    // ══════════════════════════════════════════════════════════════════════════


    // The main listener factory used by all @KafkaListener methods in this service.
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            DefaultErrorHandler errorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory);

        // Wire the error handler:
        // Retry logic, backoff intervals, and DLT routing require Java objects.
        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }


    // ══════════════════════════════════════════════════════════════════════════
    //  ERROR HANDLER (retry + DLT routing)
    //
    //  Two failure paths:
    //
    //  A) Business failure (InsufficientStockException & ResourceNotFoundException):
    //       * addNotRetryableExceptions() - skip retries entirely
    //       * consumer catches it BEFORE throwing, publishes InventoryFailedEvent
    //       * ack.acknowledge() - offset committed, partition moves on
    //
    //  B) Technical failure (any other exception):
    //       * DefaultErrorHandler retries with exponential backoff
    //       * after max attempts -> DeadLetterPublishingRecoverer -> orders.v1.DLT
    //       * DLTConsumer logs + alerts ops
    // ══════════════════════════════════════════════════════════════════════════

    /**
     * Exponential backoff retry:  500ms -> 1s -> 2s -> 4s -> 8s  (5 attempts total)
     *
     * Why is InsufficientStockException & ResourceNotFoundException are not retryable?
     *   Retrying won't create stock that doesn't exist. It's a business outcome,
     *   not a transient error. Retrying wastes time and produces confusing logs.
     *
     * Note: we do NOT add DLT routing here because the consumer handles
     * Only true technical exceptions reach this error handler and go to DLT.
     */
    @Bean
    public DefaultErrorHandler errorHandler(
            DeadLetterPublishingRecoverer deadLetterPublishingRecoverer) {

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(5);
        backOff.setInitialInterval(500L);   // first retry after 500ms
        backOff.setMultiplier(2.0);         // each retry doubles the wait
        backOff.setMaxInterval(10_000L);    // never wait more than 10s between retries

        DefaultErrorHandler handler = new DefaultErrorHandler(deadLetterPublishingRecoverer, backOff);

        // Business exceptions - never retry, never send to DLT.
        // The consumer handles these explicitly before they reach this handler.
        handler.addNotRetryableExceptions(
                InsufficientStockException.class,
                ResourceNotFoundException.class
        );

        // Deserialization errors. Message is malformed, retrying won't help.
        // Send straight to DLT on first occurrence.
        handler.addNotRetryableExceptions(
                org.springframework.kafka.support.serializer.DeserializationException.class,
                com.fasterxml.jackson.core.JsonParseException.class,
                com.fasterxml.jackson.databind.exc.InvalidFormatException.class
        );

        return handler;
    }

    /**
     * Routes messages to the DLT after all retries are exhausted.
     *
     * Why inject KafkaTemplate<String, Object> here?
     *   The DLT recoverer needs a producer to publish the failed message.
     *   The inventory-consumer application.yml already declares producer
     *   serializers (needed for publishing result events), so Spring Boot
     *   auto-creates the KafkaTemplate. We just inject it.
     */
    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaTemplate<String, Object> kafkaTemplate) {

        return new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, exception) -> new TopicPartition(ordersDltTopic, 0)
        );
    }
}