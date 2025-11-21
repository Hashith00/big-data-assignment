package com.big_data_kafka_project.order_service.model;

import lombok.Data;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@Data
public class ProductAggregate {
    
    private final String productId;
    private final String productName;
    private final AtomicReference<Double> sumOfPrices;
    private final AtomicLong orderCount;
    
    public ProductAggregate(String productId, String productName) {
        this.productId = productId;
        this.productName = productName;
        this.sumOfPrices = new AtomicReference<>(0.0);
        this.orderCount = new AtomicLong(0);
    }
    
    public void addPrice(Double price) {
        // Atomically update sum
        sumOfPrices.updateAndGet(current -> current + price);
        // Atomically increment count
        orderCount.incrementAndGet();
    }

    public Double getAveragePrice() {
        long count = orderCount.get();
        return count > 0 ? sumOfPrices.get() / count : 0.0;
    }

    
}
