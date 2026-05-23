package com.jk.kafka.orderapi.service;

import com.jk.kafka.orderapi.dto.event.EventEnvelope;
import com.jk.kafka.orderapi.dto.event.OrderPlacedEvent;
import com.jk.kafka.orderapi.dto.request.CreateOrderRequest;
import com.jk.kafka.orderapi.messaging.producer.OrderProducer;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class ProducerService {

    private final OrderProducer orderProducer;

    public CompletableFuture<SendResult<String, EventEnvelope<OrderPlacedEvent>>> createOrder(
            CreateOrderRequest request,
            String correlationId) {
        String resolvedCorrelationId = (correlationId == null || correlationId.isBlank())
                ? UUID.randomUUID().toString()
                : correlationId;

        OrderPlacedEvent event = new OrderPlacedEvent(
                request.orderId(),
                request.customerId(),
                request.productName(),
                request.quantity(),
                request.price()
        );

        return orderProducer.publishOrderPlaced(event, resolvedCorrelationId);
    }
}
