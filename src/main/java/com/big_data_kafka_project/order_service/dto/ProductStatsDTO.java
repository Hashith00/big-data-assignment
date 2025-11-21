package com.big_data_kafka_project.order_service.dto;

import com.big_data_kafka_project.order_service.model.ProductAggregate;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ProductStatsDTO {
    
    private String productId;
    private String productName;
    private Double averagePrice;
    private Long totalOrders;
    private Double totalRevenue;
    private Long timestamp;
    
    public static ProductStatsDTO fromAggregate(ProductAggregate aggregate) {
        return ProductStatsDTO.builder()
                .productId(aggregate.getProductId())
                .productName(aggregate.getProductName())
                .averagePrice(aggregate.getAveragePrice())
                .timestamp(System.currentTimeMillis())
                .build();
    }
}
