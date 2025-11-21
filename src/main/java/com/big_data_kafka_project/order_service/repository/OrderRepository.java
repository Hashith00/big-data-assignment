package com.big_data_kafka_project.order_service.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.big_data_kafka_project.order_service.entity.Order;

@Repository
public interface OrderRepository extends JpaRepository<Order, String> {

}
