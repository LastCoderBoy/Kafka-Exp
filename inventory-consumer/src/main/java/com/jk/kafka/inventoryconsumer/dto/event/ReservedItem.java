package com.jk.kafka.inventoryconsumer.dto.event;

public record ReservedItem(
        String productId,
        int quantityReserved,
        int remainingStock
) {
}
