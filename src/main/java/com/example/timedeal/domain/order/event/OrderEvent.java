package com.example.timedeal.domain.order.event;

public record OrderEvent(
        String orderNumber,
        Long userId,
        Long productId,
        Long quantity
) {
}
