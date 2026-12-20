package com.example.timedeal.domain.product.service;

import com.example.timedeal.domain.order.producer.OrderEventProducer;
import com.example.timedeal.support.ConcurrencyTestSupport.ConcurrencyResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import static com.example.timedeal.support.ConcurrencyTestSupport.runConcurrently;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

// Kafka 발행을 가짜로 바꿔 발행 지연을 흉내 낸다. 컨슈머는 띄우지 않는다.
@SpringBootTest(properties = "spring.kafka.listener.auto-startup=false")
@ActiveProfiles("test")
class RedissonLockFacadeTest {

    private static final Long PRODUCT_ID = 100L;
    private static final long INITIAL_STOCK = 50L;

    @Autowired
    private RedissonLockFacade redissonLockFacade;

    @Autowired
    private RedissonClient redissonClient;

    @MockitoBean
    private OrderEventProducer orderEventProducer;

    @BeforeEach
    void setUp() {
        redissonClient.getAtomicLong("product_stock:" + PRODUCT_ID).set(INITIAL_STOCK);
    }

    @AfterEach
    void tearDown() {
        redissonClient.getKeys().flushdb();
    }

    @Test
    @DisplayName("분산 락 경로: 이벤트 발행이 느려도 다른 주문이 락을 기다리다 실패하지 않는다")
    void decreaseStockAndCreateOrder_slow_publish_does_not_block_other_orders() throws InterruptedException {
        // 발행 한 번에 0.5초가 걸린다고 가정한다 (브로커 지연, 메타데이터 조회 등)
        doAnswer(invocation -> {
            Thread.sleep(500);
            return null;
        }).when(orderEventProducer).sendOrderEvent(any());

        ConcurrencyResult result = runConcurrently(
                () -> redissonLockFacade.decreaseStockAndCreateOrder(PRODUCT_ID, 1L, 1L), 50);

        assertThat(result.failures())
                .as("락 대기 시간 초과로 실패한 요청이 없어야 한다")
                .isEmpty();
        assertThat(result.successCount()).isEqualTo(50);
        assertThat(redissonClient.getAtomicLong("product_stock:" + PRODUCT_ID).get()).isZero();
    }

}
