package com.jk.kafka.orderapi.messaging.producer;

import com.jk.kafka.orderapi.dto.event.EventEnvelope;
import com.jk.kafka.orderapi.dto.event.OrderPlacedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class OrderProducer {

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    private final KafkaTemplate<String, EventEnvelope<OrderPlacedEvent>> kafkaTemplate;


    public CompletableFuture<SendResult<String, EventEnvelope<OrderPlacedEvent>>> publishOrderPlaced(
            OrderPlacedEvent event, String correlationId) {

        EventEnvelope<OrderPlacedEvent> envelope = EventEnvelope.of(
                "OrderPlaced",
                "v1",
                "order-api",
                event
        );

        ProducerRecord<String, EventEnvelope<OrderPlacedEvent>> record =
                new ProducerRecord<>(ordersTopic, null, event.orderId(), envelope);
        record.headers().add("X-Correlation-ID", correlationId.getBytes(StandardCharsets.UTF_8));


        return kafkaTemplate.send(record)
                .thenApply(result -> {
                    log.info("Sent order {} to partition {} offset {}",
                            event.orderId(),
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset());
                    return result;
                })
                .exceptionally(ex -> {
                    log.error("Failed to send order {}: {}", event.orderId(), ex.getMessage());
                    throw new RuntimeException("Producer-Kafka send failed", ex);
                });
    }

}
