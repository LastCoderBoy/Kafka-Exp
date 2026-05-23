package com.jk.kafka.inventoryconsumer.dto.event;

import java.time.Instant;
import java.util.List;

public record InventoryReservedEvent(
        String orderId,
        String reservationId,
        List<ReservedItem> items,
        Instant reservedUntil
) {
}
