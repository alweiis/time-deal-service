package com.example.timedeal.domain.order.service;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import com.example.timedeal.domain.order.dto.OrderStatusResponse;
import com.example.timedeal.domain.order.entity.Order;
import com.example.timedeal.domain.order.entity.OrderStatus;
import com.example.timedeal.domain.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import org.redisson.api.RBucket;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;

@Service
@RequiredArgsConstructor
public class OrderStatusService {

    private static final String STATUS_KEY_PREFIX = "order:status:";
    private static final Duration PENDING_TTL = Duration.ofDays(1);

    private final OrderRepository orderRepository;
    private final RedissonClient redissonClient;

    /**
     * 주문을 접수했다는 사실을 남긴다. 결과(COMPLETED, FAILED)는 Consumer가 DB에 저장한다
     */
    public void recordPending(String orderNumber) {
        RBucket<String> statusBucket = redissonClient.getBucket(STATUS_KEY_PREFIX + orderNumber);
        statusBucket.set(OrderStatus.PENDING.name(), PENDING_TTL);
    }

    /**
     * 최종 결과가 있는 DB를 먼저 본다. 처리가 끝난 뒤에도 Redis에는 PENDING이 남아 있기 때문이다
     */
    public OrderStatusResponse getOrderStatus(String orderNumber) {
        Optional<Order> savedOrder = orderRepository.findByOrderNumber(orderNumber);
        if (savedOrder.isPresent()) {
            return OrderStatusResponse.from(savedOrder.get());
        }

        RBucket<String> statusBucket = redissonClient.getBucket(STATUS_KEY_PREFIX + orderNumber);
        if (statusBucket.isExists()) {
            return OrderStatusResponse.pending(orderNumber);
        }
        throw new BusinessException(ErrorCode.ORDER_NOT_FOUND);
    }
}
