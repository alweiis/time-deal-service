package com.example.timedeal.domain.order.service;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import lombok.RequiredArgsConstructor;
import org.redisson.api.RBucket;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * 같은 주문 요청이 여러 번 와도 한 번만 접수한다
 */
@Service
@RequiredArgsConstructor
public class OrderIdempotencyService {

    private static final String KEY_PREFIX = "order:idempotency:";
    private static final String PROCESSING = "PROCESSING";
    // 접수가 끝나기 전에 만료되지 않도록 락 대기(10초)와 Kafka 발행 대기(최대 60초)를 더한 것보다 길게 잡는다
    private static final Duration PROCESSING_TTL = Duration.ofMinutes(2);
    private static final Duration ACCEPTED_TTL = Duration.ofDays(1);

    private final RedissonClient redissonClient;

    /**
     * 처음 온 키면 주문을 접수하고, 이미 접수한 키면 처음 발급한 주문 번호를 돌려준다.
     * 키가 없으면 중복을 확인하지 않는다
     */
    public String executeOnce(Long userId, String idempotencyKey, Supplier<String> createOrder) {
        if (!StringUtils.hasText(idempotencyKey)) {
            return createOrder.get();
        }

        // 다른 사용자가 우연히 같은 키를 보내도 섞이지 않게 userId를 함께 쓴다
        RBucket<String> bucket = redissonClient.getBucket(KEY_PREFIX + userId + ":" + idempotencyKey);

        if (!bucket.setIfAbsent(PROCESSING, PROCESSING_TTL)) {
            String savedValue = bucket.get();
            // 확인하는 사이에 키가 지워졌으면 null이다. 이때도 다시 시도하게 한다
            if (savedValue == null || savedValue.equals(PROCESSING)) {
                throw new BusinessException(ErrorCode.ORDER_IN_PROGRESS);
            }
            return savedValue;
        }

        String orderNumber;
        try {
            orderNumber = createOrder.get();
        } catch (RuntimeException e) {
            // 접수하지 못했으므로 같은 키로 다시 시도할 수 있게 한다
            bucket.delete();
            throw e;
        }
        bucket.set(orderNumber, ACCEPTED_TTL);
        return orderNumber;
    }
}
