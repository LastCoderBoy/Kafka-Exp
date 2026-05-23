package com.jk.kafka.inventoryconsumer.dto.event;

import java.util.List;

public record InventoryFailedEvent(
        String orderId,
        String customerId,
        FailureReason reason,
        List<FailedItem> items,
        String message
) {
}
