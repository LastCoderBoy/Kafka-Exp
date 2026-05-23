package com.jk.kafka.inventoryconsumer.dto.event;

import java.math.BigDecimal;

public record OrderPlacedEvent(
        String orderId,
        String customerId,
        String name,
        int quantity,
        BigDecimal price
) {
}
