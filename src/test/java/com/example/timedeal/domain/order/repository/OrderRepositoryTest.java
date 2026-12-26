package com.example.timedeal.domain.order.repository;

import com.example.timedeal.config.JpaConfig;
import com.example.timedeal.domain.order.entity.Order;
import com.example.timedeal.domain.order.entity.OrderStatus;
import com.example.timedeal.support.TestcontainersConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.boot.test.autoconfigure.orm.jpa.TestEntityManager;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;

import java.time.LocalDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
@Import({JpaConfig.class, TestcontainersConfig.class})
class OrderRepositoryTest {

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private TestEntityManager entityManager;

    @Test
    @DisplayName("주문을 저장하면 생성 시각이 Auditing으로 채워진다")
    void save_sets_createdAt_by_auditing() {
        LocalDateTime before = LocalDateTime.now();
        String orderNumber = UUID.randomUUID().toString();
        Order order = Order.completed(orderNumber, 1L, 1L, 10L);
        Order savedOrder = orderRepository.save(order);
        LocalDateTime after = LocalDateTime.now();

        assertThat(savedOrder.getCreatedAt()).isBetween(before, after);
    }

    @Test
    @DisplayName("주문 번호로 주문을 조회하면 저장한 주문과 상태를 돌려준다")
    void findByOrderNumber_returns_saved_order() {
        String orderNumber = UUID.randomUUID().toString();
        Order order = Order.completed(orderNumber, 1L, 1L, 10L);
        Order savedOrder = orderRepository.save(order);
        entityManager.flush();
        entityManager.clear();
        assertThat(orderRepository.findByOrderNumber(orderNumber).get().getId()).isEqualTo(savedOrder.getId());
        assertThat(orderRepository.findByOrderNumber(orderNumber).get().getStatus()).isEqualTo(OrderStatus.COMPLETED);
    }

    @Test
    @DisplayName("같은 주문 번호로 주문을 두 번 저장하면 unique 제약 위반으로 실패한다")
    void save_rejects_duplicate_orderNumber() {
        String orderNumber = UUID.randomUUID().toString();
        orderRepository.saveAndFlush(Order.completed(orderNumber, 1L, 1L, 10L));

        assertThatThrownBy(() -> orderRepository.saveAndFlush(Order.completed(orderNumber, 1L, 1L, 10L)))
                .isInstanceOf(DataIntegrityViolationException.class);
    }
}
