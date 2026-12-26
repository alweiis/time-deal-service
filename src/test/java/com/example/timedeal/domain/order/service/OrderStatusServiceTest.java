package com.example.timedeal.domain.order.service;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import com.example.timedeal.domain.order.dto.OrderStatusResponse;
import com.example.timedeal.domain.order.entity.Order;
import com.example.timedeal.domain.order.entity.OrderStatus;
import com.example.timedeal.domain.order.repository.OrderRepository;
import com.example.timedeal.support.TestcontainersConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@ActiveProfiles("test")
@Import(TestcontainersConfig.class)
class OrderStatusServiceTest {

    @Autowired
    private OrderStatusService orderStatusService;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private RedissonClient redissonClient;

    @AfterEach
    void tearDown() {
        orderRepository.deleteAllInBatch();
        redissonClient.getKeys().flushdb();
    }

    @Test
    @DisplayName("아직 처리되지 않은 주문을 조회하면 PENDING을 돌려준다")
    void getOrderStatus_returns_pending_before_order_is_saved() {
        // given: 접수만 되고 DB에는 아직 없는 주문
        String orderNumber = UUID.randomUUID().toString();
        orderStatusService.recordPending(orderNumber);

        // when
        OrderStatusResponse response = orderStatusService.getOrderStatus(orderNumber);

        // then: DB에 저장되기 전이라 수량과 생성 시각은 null이다
        assertThat(response).isEqualTo(OrderStatusResponse.pending(orderNumber));
    }

    @Test
    @DisplayName("Redis에 PENDING이 남아 있어도 DB에 저장된 결과를 돌려준다")
    void getOrderStatus_returns_saved_result_even_if_pending_remains() {
        // given: 처리가 끝났지만 Redis에는 PENDING이 남아 있는 주문
        String orderNumber = UUID.randomUUID().toString();
        orderStatusService.recordPending(orderNumber);
        orderRepository.save(Order.completed(orderNumber, 1L, 1L, 2L));

        // when
        OrderStatusResponse response = orderStatusService.getOrderStatus(orderNumber);

        // then
        assertThat(response.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(response.quantity()).isEqualTo(2L);
        assertThat(response.createdAt()).isNotNull();
    }

    @Test
    @DisplayName("없는 주문 번호를 조회하면 ORDER_NOT_FOUND 예외가 발생한다")
    void getOrderStatus_unknown_order_number_throws_exception() {
        // given: 접수한 적 없는 주문 번호
        String unknownOrderNumber = UUID.randomUUID().toString();

        // when & then
        assertThatThrownBy(() -> orderStatusService.getOrderStatus(unknownOrderNumber))
                .isInstanceOfSatisfying(BusinessException.class,
                        ex -> assertThat(ex.getErrorCode()).isEqualTo(ErrorCode.ORDER_NOT_FOUND));
    }

}
