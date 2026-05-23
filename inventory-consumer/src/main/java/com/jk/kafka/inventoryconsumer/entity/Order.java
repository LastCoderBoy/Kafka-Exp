package com.jk.kafka.inventoryconsumer.entity;

import lombok.*;

import java.math.BigDecimal;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class Order {

    private String id;
    private String customerId;
    private String name;
    private int quantity;
    private BigDecimal price;
    private OrderStatus status;
}
