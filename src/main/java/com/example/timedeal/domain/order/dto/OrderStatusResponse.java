package com.example.timedeal.domain.order.dto;

import com.example.timedeal.domain.order.entity.Order;
import com.example.timedeal.domain.order.entity.OrderStatus;

import java.time.LocalDateTime;

/**
 * 주문 상태 조회 결과. PENDING은 Redis에 상태만 있어서 quantity와 createdAt이 null이다
 */
public record OrderStatusResponse(
        String orderNumber,
        OrderStatus status,
        Long quantity,
        LocalDateTime createdAt
) {

    public static OrderStatusResponse pending(String orderNumber) {
        return new OrderStatusResponse(orderNumber, OrderStatus.PENDING, null, null);
    }

    public static OrderStatusResponse from(Order order) {
        return new OrderStatusResponse(
                order.getOrderNumber(),
                order.getStatus(),
                order.getQuantity(),
                order.getCreatedAt()
        );
    }
}
