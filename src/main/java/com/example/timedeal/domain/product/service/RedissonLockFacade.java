package com.example.timedeal.domain.product.service;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import com.example.timedeal.domain.order.event.OrderEvent;
import com.example.timedeal.domain.order.producer.OrderEventProducer;
import com.example.timedeal.domain.order.service.OrderStatusService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RAtomicLong;
import org.redisson.api.RLock;
import org.redisson.api.RScript;
import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class RedissonLockFacade {

    private final RedissonClient redissonClient;
    private final ProductService productService;
    private final OrderEventProducer orderEventProducer;
    private final OrderStatusService orderStatusService;

    /**
     * 분산 락을 잡고 DB 재고를 직접 차감한다.
     * 주문 API에서는 쓰지 않고, 동시성 제어 방식을 비교하는 테스트에서 사용한다
     */
    public void decreaseStock(Long productId, Long quantity) {
        RLock lock = redissonClient.getLock("product_lock:" + productId);

        try {
            // 최대 10초 기다리고, 락을 얻은 뒤 1초가 지나면 자동으로 풀린다
            boolean available = lock.tryLock(10, 1, TimeUnit.SECONDS);

            if (!available) {
                log.info("lock 획득 실패 (상품 ID: {})", productId);
                return;
            }

            // 이 호출이 끝나면 커밋까지 끝난 상태다. 그래서 정상적인 경우 락은 커밋 뒤에 풀린다
            productService.decreaseStock(productId, quantity);
        } catch (InterruptedException e) {
            // 호출한 쪽이 알 수 있게 인터럽트 상태를 되살린다
            Thread.currentThread().interrupt();
            throw new BusinessException(ErrorCode.INTERNAL_SERVER_ERROR, e);
        } finally {
            // 점유 시간이 지나 이미 풀렸을 수 있어, 아직 내가 가진 락일 때만 푼다
            if (lock.isLocked() && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    /**
     * 분산 락을 잡고 Redis 재고를 차감한 뒤 주문 이벤트를 발행한다. 발급한 주문 번호를 돌려준다
     */
    public String decreaseStockAndCreateOrder(Long productId, Long userId, Long quantity) {
        RLock lock = redissonClient.getLock("product_lock:" + productId);
        long remainStock;

        try {
            // 최대 10초 기다린다. 점유 시간을 정하지 않아, 락 안의 일이 끝날 때까지 watchdog이 연장한다
            boolean available = lock.tryLock(10, TimeUnit.SECONDS);

            if (!available) {
                throw new BusinessException(ErrorCode.INTERNAL_SERVER_ERROR);
            }

            RAtomicLong stockCounter = redissonClient.getAtomicLong("product_stock:" + productId);
            // 재고 키가 없으면 0으로 보아 품절로 처리된다
            remainStock = stockCounter.addAndGet(-quantity);

            if (remainStock < 0) {
                // 재고가 부족하면 차감한 수량을 되돌린다
                stockCounter.addAndGet(quantity);
                throw new BusinessException(ErrorCode.OUT_OF_STOCK);
            }
        } catch (InterruptedException e) {
            // 호출한 쪽이 알 수 있게 인터럽트 상태를 되살린다
            Thread.currentThread().interrupt();
            throw new BusinessException(ErrorCode.INTERNAL_SERVER_ERROR, e);
        } finally {
            if (lock.isLocked() && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }

        // 이벤트 발행은 락을 푼 뒤에 한다. 발행이 느려도 다른 주문이 락을 기다리지 않게 하기 위해서다
        String orderNumber = UUID.randomUUID().toString();
        OrderEvent event = new OrderEvent(orderNumber, userId, productId, quantity);
        // 발행보다 먼저 기록한다. 기록에 실패하면 발행하지 않아, 실패로 응답한 주문이 나중에 처리되는 일을 막는다
        orderStatusService.recordPending(orderNumber);
        orderEventProducer.sendOrderEvent(event);
        log.info("[분산락] 주문 이벤트 발행 성공 (남은 Redis 재고: {})", remainStock);

        return orderNumber;
    }

    /**
     * 재고 확인과 차감을 Lua 스크립트로 한 번에 실행해, 락 없이 초과 판매를 막는다. 발급한 주문 번호를 돌려준다
     */
    public String decreaseStockWithLua(Long productId, Long userId, Long quantity) {
        String stockKey = "product_stock:" + productId;

        // 0 이상: 차감 후 남은 재고, -1: 재고 키 없음, -2: 재고 부족
        String script =
            """
            local stock = redis.call('get', KEYS[1])
            if not stock then return -1 end
            if tonumber(stock) >= tonumber(ARGV[1]) then
                return redis.call('decrby', KEYS[1], ARGV[1])
            else
                return -2
            end
            """;

        // 기본 코덱은 값을 이진 형식으로 바꿔 Lua의 tonumber가 읽지 못한다. 그래서 문자열 그대로 보낸다
        Object evalResult = redissonClient.getScript(StringCodec.INSTANCE)
                .eval(RScript.Mode.READ_WRITE,
                        script,
                        RScript.ReturnType.VALUE,
                        java.util.Collections.singletonList(stockKey),
                        quantity.toString());

        Long result = Long.valueOf(evalResult.toString());
        String orderNumber;

        if (result >= 0) {
            orderNumber = UUID.randomUUID().toString();
            OrderEvent event = new OrderEvent(orderNumber, userId, productId, quantity);
            // 발행보다 먼저 기록한다. 기록에 실패하면 발행하지 않아, 실패로 응답한 주문이 나중에 처리되는 일을 막는다
            orderStatusService.recordPending(orderNumber);
            orderEventProducer.sendOrderEvent(event);
            log.info("[Lua] 주문 이벤트 발행 성공 (남은 재고: {})", result);
        } else if (result == -2) {
            throw new BusinessException(ErrorCode.OUT_OF_STOCK);
        } else {
            throw new BusinessException(ErrorCode.PRODUCT_NOT_FOUND);
        }
        return orderNumber;
    }
}
