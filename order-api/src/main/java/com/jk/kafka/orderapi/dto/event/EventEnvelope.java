package com.jk.kafka.orderapi.dto.event;

import java.time.Instant;
import java.util.UUID;

public record EventEnvelope<T>(
        String eventId,        // UUID - idempotency key for consumers
        String eventType,      // "OrderPlaced" or "InventoryReserved"
        String version,        // "v1" - increment when schema changes
        String source,         // "order-api" or "inventory-consumer"
        Instant occurredAt,    // when the fact happened (not sent)
        T payload              // the actual event data
) {
    public static <T> EventEnvelope<T> of(
            String type,
            String version,
            String source,
            T payload) {
        return new EventEnvelope<>(
                UUID.randomUUID().toString(),
                type,
                version,
                source,
                Instant.now(),
                payload
        );
    }
}
