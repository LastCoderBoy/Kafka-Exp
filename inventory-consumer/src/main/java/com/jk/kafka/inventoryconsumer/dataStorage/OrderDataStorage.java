package com.jk.kafka.inventoryconsumer.dataStorage;

import com.jk.kafka.inventoryconsumer.entity.Order;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;

// In-memory Data Storage
@Component
public class OrderDataStorage {

    private final ConcurrentHashMap<String, Order> orders = new ConcurrentHashMap<>();

    public Order save(Order order) {
        return orders.put(order.getId(), order);
    }

    public Order findById(String id) {
        return orders.get(id);
    }

    public boolean exists(String id) {
        return orders.containsKey(id);
    }

    public Collection<Order> findAll() {
        return orders.values();
    }

    public Order remove(String id) {
        return orders.remove(id);
    }
}
