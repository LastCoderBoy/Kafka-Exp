package com.jk.kafka.orderapi.controller;

import com.jk.kafka.orderapi.dto.event.EventEnvelope;
import com.jk.kafka.orderapi.dto.event.OrderPlacedEvent;
import com.jk.kafka.orderapi.dto.request.CreateOrderRequest;
import com.jk.kafka.orderapi.service.ProducerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.support.SendResult;
import org.springframework.web.bind.annotation.*;
import jakarta.validation.Valid;

import java.util.concurrent.CompletableFuture;

@Slf4j
@RequiredArgsConstructor
@RestController
@RequestMapping("/producer")
public class ProducerController {

    private final ProducerService producerService;

    @PostMapping("/publish")
    public ResponseEntity<?> publishOrder(@RequestBody @Valid CreateOrderRequest request) {
        log.info("[PRODUCER-CONTROLLER] Publishing order for customerId: {}", request.customerId());

        CompletableFuture<SendResult<String, EventEnvelope<OrderPlacedEvent>>> order =
                producerService.createOrder(request, null);

        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body("Order placed successfully, processing...");
    }
}
