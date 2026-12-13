package com.example.timedeal.domain.order.repository;

import com.example.timedeal.domain.order.entity.Order;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderRepository extends JpaRepository<Order, Long> {

    long countByProductId(Long productId);
}
