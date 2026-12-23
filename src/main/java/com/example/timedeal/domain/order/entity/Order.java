package com.example.timedeal.domain.order.entity;

import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;

import java.time.LocalDateTime;

@Entity
@Table(name = "orders")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@EntityListeners(AuditingEntityListener.class)
public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private Long userId;
    private Long productId;

    @Column(unique = true, nullable = false, length = 36)
    private String orderNumber;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private OrderStatus status;

    private Long quantity;

    @CreatedDate
    private LocalDateTime createdAt;

    private Order(String orderNumber, Long userId, Long productId, Long quantity, OrderStatus status) {
        this.orderNumber = orderNumber;
        this.userId = userId;
        this.productId = productId;
        this.quantity = quantity;
        this.status = status;
    }

    public static Order completed(String orderNumber, Long userId, Long productId, Long quantity) {
        return new Order(orderNumber, userId, productId, quantity, OrderStatus.COMPLETED);
    }

    public static Order failed(String orderNumber, Long userId, Long productId, Long quantity) {
        return new Order(orderNumber, userId, productId, quantity, OrderStatus.FAILED);
    }
}
