package com.jk.kafka.inventoryconsumer.dto.event;

public record FailedItem(
        String productId,
        int quantityRequested,
        int quantityAvailable
) {
}
