package com.jk.kafka.orderapi.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;

public record CreateOrderRequest(
        @NotNull(message = "orderID is required")
        String orderId,

        @NotBlank(message = "customerId is required")
        String customerId,

        @NotBlank(message = "productName is required")
        String productName,

        @NotNull(message = "quantity is required")
        int quantity,

        @NotNull(message = "price is required")
        BigDecimal price
) {
}
