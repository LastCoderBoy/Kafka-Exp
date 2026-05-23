package com.jk.kafka.inventoryconsumer.dto.event;

import java.time.Instant;
import java.util.UUID;

public record EventEnvelope<T>(
        String eventId,
        String eventType,
        String version,
        String source,
        Instant occurredAt,
        T payload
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
