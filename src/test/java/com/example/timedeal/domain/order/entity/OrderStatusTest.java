package com.example.timedeal.domain.order.entity;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class OrderStatusTest {

    @ParameterizedTest
    @EnumSource(value = OrderStatus.class, names = {"COMPLETED", "FAILED"})
    @DisplayName("결과가 정해진 상태(COMPLETED, FAILED)는 최종 상태다")
    void isFinal_returns_true_for_result_status(OrderStatus orderStatus) {
        Assertions.assertTrue(orderStatus.isFinal());
    }

    @ParameterizedTest
    @EnumSource(value = OrderStatus.class, names = {"PENDING"})
    @DisplayName("처리 중(PENDING)은 최종 상태가 아니다")
    void isFinal_returns_false_for_pending(OrderStatus orderStatus) {
        Assertions.assertFalse(orderStatus.isFinal());
    }
}
