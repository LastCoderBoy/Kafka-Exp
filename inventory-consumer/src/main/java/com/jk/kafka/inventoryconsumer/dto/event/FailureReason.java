package com.jk.kafka.inventoryconsumer.dto.event;

public enum FailureReason {
    INSUFFICIENT_STOCK,
    PRODUCT_NOT_FOUND,
    PRODUCT_DISCONTINUED,
    RESERVATION_CONFLICT
}
