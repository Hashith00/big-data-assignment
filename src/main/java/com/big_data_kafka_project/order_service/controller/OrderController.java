package com.big_data_kafka_project.order_service.controller;

import com.big_data_kafka_project.order_service.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/orders")
public class OrderController {

    @Autowired
    private OrderService orderService;

    @PostMapping("/create")
    public ResponseEntity<Map<String, String>> createOrder(
            @RequestParam String productId,
            @RequestParam String productName,
            @RequestParam Integer quantity,
            @RequestParam Double price) {
        
        String orderId = UUID.randomUUID().toString();
        
        try {
            orderService.publishOrder(orderId, productId, productName, quantity, price);
            
            Map<String, String> response = new HashMap<>();
            response.put("orderId", orderId);
            response.put("status", "PUBLISHED");
            response.put("message", "Order published with Kafka-level retries");
            
            return ResponseEntity.ok(response);
            
        } catch (Exception e) {
            log.error("Failed to create order", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(Map.of("error", e.getMessage()));
        }
    }

    /**
     * Health check endpoint
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of(
                "status", "UP",
                "service", "order-service"
        ));
    }
}
