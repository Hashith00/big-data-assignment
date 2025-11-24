package com.big_data_kafka_project.order_service.service;

import com.big_data_kafka_project.order_service.avro.Order;
import com.big_data_kafka_project.order_service.avro.ProductStats;
import com.big_data_kafka_project.order_service.model.ProductAggregate;
import com.big_data_kafka_project.order_service.repository.OrderRepository;

import lombok.extern.slf4j.Slf4j;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class OrderService {

    @Value("${kafka.topics.order.requested}")
    private String orderRequestedTopic;

    @Value("${spring.kafka.topic.order.requested.dlq}")
    private String orderRequestedDlqTopic;

    @Value("${kafka.topics.stats:product-stats}")
    private String statsTopic;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private OrderRepository orderRepository;

    private final ConcurrentHashMap<String, ProductAggregate> productAggregates = new ConcurrentHashMap<>();


    public void publishOrder(String orderId, String productId, String productName, Integer quantity, Double price) {
        // Create Avro Order for Avro serialization
        Order order = Order.newBuilder()
                .setOrderId(orderId)
                .setProductId(productId)
                .setProductName(productName)
                .setQuantity(quantity)
                .setPrice(price)
                .build();

        log.info("Attempting to publish order: orderId={}, productId={}, productName={}, quantity={}, price={}", 
                orderId, productId, productName, quantity, price);

        kafkaTemplate.send(orderRequestedTopic, orderId, order)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            log.info("Successfully published Order: orderId={}, productId={}, productName={}, price={}, topic={}, partition={}, offset={}", 
                                    orderId, productId, productName, price, orderRequestedTopic, 
                                    result.getRecordMetadata().partition(), 
                                    result.getRecordMetadata().offset());
                        } else {
                            log.error("Failed to publish Order after retries: orderId={}, productId={}, productName={}, price={}, topic={}, error={}", 
                                    orderId, productId, productName, price, orderRequestedTopic, ex.getMessage(), ex);
                            
                            // Send to Dead Letter Queue
                            sendToDeadLetterQueue(order, ex);
                        }
                    });
    }

    private void sendToDeadLetterQueue(Order order, Throwable exception) {
        try {
            log.warn("Sending failed order to DLQ: orderId={}, productId={}, reason={}", 
                    order.getOrderId(), order.getProductId(), exception.getMessage());
            
            kafkaTemplate.send(orderRequestedDlqTopic, order.getOrderId().toString(), order)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            log.info("Successfully sent order to DLQ: orderId={}, topic={}, partition={}, offset={}", 
                                    order.getOrderId(), orderRequestedDlqTopic,
                                    result.getRecordMetadata().partition(), 
                                    result.getRecordMetadata().offset());
                        } else {
                            log.error("CRITICAL: Failed to send order to DLQ: orderId={}, error={}", 
                                    order.getOrderId(), ex.getMessage(), ex);
                        }
                    });
        } catch (Exception e) {
            log.error("CRITICAL: Exception while sending to DLQ: orderId={}, error={}", 
                    order.getOrderId(), e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "${kafka.topics.order.requested}", groupId = "${spring.kafka.consumer.group-id}")
    public void handleOrderCreated(ConsumerRecord<String, Order> record, Acknowledgment acknowledgment) {
        
        try {
            Order order = record.value();
            String topic = record.topic();
            int partition = record.partition();
            long offset = record.offset();
            
            log.info("Received Order: orderId={}, productId={}, price={}, topic={}, partition={}, offset={}", 
                    order.getOrderId(), order.getProductId(), order.getPrice(), topic, partition, offset);
            
            // Step 1: Save order to database
            processOrder(order);
            
            // Step 2: Update in-memory aggregation
            updateProductStatistics(order);
            
            // Step 3: Acknowledge message
            acknowledgment.acknowledge();
            
        } catch (Exception e) {
            Order order = record.value();
            log.error("Error processing order: orderId={}, error={}", order.getOrderId(), e.getMessage(), e);
            sendToDeadLetterQueue(order, e);
        }
    }
    
    private void updateProductStatistics(Order order) {
        try {
            String productId = order.getProductId().toString();
            String productName = order.getProductName().toString();
            Double price = order.getPrice();
            
            ProductAggregate aggregate = productAggregates.computeIfAbsent(
                    productId, 
                    id -> new ProductAggregate(id, productName)
            );
            
            aggregate.addPrice(price);
            
            ProductStats stats = ProductStats.newBuilder()
                    .setProductId(aggregate.getProductId())
                    .setProductName(aggregate.getProductName())
                    .setAveragePrice(aggregate.getAveragePrice())
                    // set total orders and total revenue so Avro builder has all required fields
                    .setTotalOrders(aggregate.getOrderCount().get())
                    .setTotalRevenue(aggregate.getSumOfPrices().get())
                    .setTimestamp(System.currentTimeMillis())
                    .build();
            
            log.info("Updated stats for product: productId={}, averagePrice={}, totalOrders={}, totalRevenue={}", 
                    stats.getProductId(), stats.getAveragePrice(), stats.getTotalOrders(), stats.getTotalRevenue());
            

            kafkaTemplate.send(statsTopic, productId, stats)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            log.info("Published stats: productId={}, averagePrice={}, topic={}, partition={}, offset={}", 
                                    productId, stats.getAveragePrice(), statsTopic,
                                    result.getRecordMetadata().partition(), 
                                    result.getRecordMetadata().offset());
                        } else {
                            log.error("Failed to publish stats: productId={}, error={}", productId, ex.getMessage(), ex);
                        }
                    });
                    
        } catch (Exception e) {
            log.error("Error updating product statistics: orderId={}, error={}", order.getOrderId(), e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "${spring.kafka.topic.order.requested.dlq}", groupId = "dlq-processor-group")
    public void processDlqMessages(ConsumerRecord<String, Order> record) {
        Order order = record.value();
        log.info("Processing DLQ message: orderId={}", order.getOrderId());
    }

    private void processOrder(Order avroOrder) {
        try {
            // Convert Avro Order to JPA Entity
            com.big_data_kafka_project.order_service.entity.Order entityOrder = 
                    com.big_data_kafka_project.order_service.entity.Order.builder()
                    .orderId(avroOrder.getOrderId().toString())
                    .productId(avroOrder.getProductId().toString())
                    .productName(avroOrder.getProductName().toString())
                    .quantity(avroOrder.getQuantity())
                    .price(java.math.BigDecimal.valueOf(avroOrder.getPrice()))
                    .build();
            
            com.big_data_kafka_project.order_service.entity.Order createdOrder = orderRepository.save(entityOrder);
            log.info("Saved order to database: orderId={}, productId={}, price={}", 
                    createdOrder.getOrderId(), createdOrder.getProductId(), createdOrder.getPrice());
        } catch (Exception e) {
            log.error("Failed to save order: orderId={}, error={}", avroOrder.getOrderId(), e.getMessage(), e);
        }
    }
}
