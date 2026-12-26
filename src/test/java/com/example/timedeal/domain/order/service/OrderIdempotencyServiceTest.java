package com.example.timedeal.domain.order.service;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import com.example.timedeal.support.ConcurrencyTestSupport.ConcurrencyResult;
import com.example.timedeal.support.TestcontainersConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static com.example.timedeal.support.ConcurrencyTestSupport.runConcurrently;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@ActiveProfiles("test")
@Import(TestcontainersConfig.class)
class OrderIdempotencyServiceTest {

    private static final Long USER_ID = 1L;

    @Autowired
    private OrderIdempotencyService orderIdempotencyService;

    @Autowired
    private RedissonClient redissonClient;

    // 실제 접수 대신 실행 횟수를 세고, 부를 때마다 새 주문 번호를 만든다
    private final AtomicInteger createCount = new AtomicInteger();
    private final Supplier<String> createOrder = () -> {
        createCount.incrementAndGet();
        return UUID.randomUUID().toString();
    };

    @AfterEach
    void tearDown() {
        redissonClient.getKeys().flushdb();
    }

    @Test
    @DisplayName("같은 키로 다시 요청하면 접수하지 않고 처음 발급한 주문 번호를 돌려준다")
    void executeOnce_same_key_returns_first_order_number() {
        String idempotencyKey = UUID.randomUUID().toString();

        String firstOrderNumber = orderIdempotencyService.executeOnce(USER_ID, idempotencyKey, createOrder);
        String secondOrderNumber = orderIdempotencyService.executeOnce(USER_ID, idempotencyKey, createOrder);

        assertThat(secondOrderNumber).isEqualTo(firstOrderNumber);
        assertThat(createCount).hasValue(1);
    }

    @Test
    @DisplayName("같은 키로 동시에 100번 요청해도 한 번만 접수한다")
    void executeOnce_concurrent_same_key_creates_order_once() throws InterruptedException {
        String idempotencyKey = UUID.randomUUID().toString();
        Set<String> orderNumbers = ConcurrentHashMap.newKeySet();

        ConcurrencyResult result = runConcurrently(
                () -> orderNumbers.add(orderIdempotencyService.executeOnce(USER_ID, idempotencyKey, createOrder)), 100);

        assertThat(createCount).hasValue(1);
        assertThat(orderNumbers).hasSize(1);
        // 접수가 끝나기 전에 온 요청은 처리 중이라는 예외만 받는다
        assertThat(result.failures())
                .allSatisfy(e -> assertThat(e)
                        .isInstanceOfSatisfying(BusinessException.class,
                                be -> assertThat(be.getErrorCode()).isEqualTo(ErrorCode.ORDER_IN_PROGRESS)));
    }

    @Test
    @DisplayName("접수가 끝나기 전에 같은 키로 요청하면 ORDER_IN_PROGRESS 예외가 발생한다")
    void executeOnce_same_key_in_progress_throws_exception() {
        String idempotencyKey = UUID.randomUUID().toString();

        // 접수하는 도중에 같은 키로 한 번 더 요청해, 처리 중인 상태를 확실히 만든다
        orderIdempotencyService.executeOnce(USER_ID, idempotencyKey, () -> {
            assertThatThrownBy(() -> orderIdempotencyService.executeOnce(USER_ID, idempotencyKey, createOrder))
                    .isInstanceOfSatisfying(BusinessException.class,
                            ex -> assertThat(ex.getErrorCode()).isEqualTo(ErrorCode.ORDER_IN_PROGRESS));
            return UUID.randomUUID().toString();
        });

        assertThat(createCount).hasValue(0);
    }

    @Test
    @DisplayName("접수에 실패한 키로 다시 요청하면 새로 접수한다")
    void executeOnce_failed_key_can_be_retried() {
        String idempotencyKey = UUID.randomUUID().toString();
        assertThatThrownBy(() -> orderIdempotencyService.executeOnce(USER_ID, idempotencyKey, () -> {
            throw new BusinessException(ErrorCode.OUT_OF_STOCK);
        })).isInstanceOf(BusinessException.class);

        orderIdempotencyService.executeOnce(USER_ID, idempotencyKey, createOrder);

        assertThat(createCount).hasValue(1);
    }

    @Test
    @DisplayName("키가 없으면 요청마다 접수한다")
    void executeOnce_without_key_creates_order_every_time() {
        orderIdempotencyService.executeOnce(USER_ID, null, createOrder);
        orderIdempotencyService.executeOnce(USER_ID, null, createOrder);

        assertThat(createCount).hasValue(2);
    }
}
