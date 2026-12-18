package com.example.timedeal.domain.order.repository;

import com.example.timedeal.config.JpaConfig;
import com.example.timedeal.domain.order.entity.Order;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@Import(JpaConfig.class)
class OrderRepositoryTest {

    @Autowired
    private OrderRepository orderRepository;

    @Test
    @DisplayName("주문을 저장하면 생성 시각이 Auditing으로 채워진다")
    void save_sets_createdAt_by_auditing() {
        LocalDateTime before = LocalDateTime.now();
        Order order = new Order(1L, 1L, 10L);
        Order savedOrder = orderRepository.save(order);
        LocalDateTime after = LocalDateTime.now();

        assertThat(savedOrder.getCreatedAt()).isBetween(before, after);
    }
}
