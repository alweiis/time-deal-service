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

    // Redis 분산 락 획득 후 DB에 직접 동기(Sync) 업데이트
    public void decreaseStock(Long productId, Long quantity) {
        // 1. Redis에서 락 객체 가져오기
        RLock lock = redissonClient.getLock("product_lock:" + productId);

        try {
            // 2. 락 획득 시도 (최대 10초 대기, 락 획득 후 1초 지나면 자동 해제)
            boolean available = lock.tryLock(10, 1, TimeUnit.SECONDS);

            if (!available) {
                log.info("lock 획득 실패 (상품 ID: {})", productId);
                return;
            }

            // 3. 락 획득에 성공했다면, 실제 트랜잭션이 걸린 비즈니스 로직 호출
            productService.decreaseStock(productId, quantity);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // InterruptedException 복구
            throw new BusinessException(ErrorCode.INTERNAL_SERVER_ERROR);
        } finally {
            // 4. 로직이 다 끝났거나 예외가 발생해도 반드시 락을 해제
            if (lock.isLocked() && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    // Redis 카운터(게이트키퍼) 확인 후 Kafka 비동기(Async) 이벤트 발행
    public String decreaseStockAndCreateOrder(Long productId, Long userId, Long quantity) {
        RLock lock = redissonClient.getLock("product_lock:" + productId);
        long remainStock;

        try {
            // 1. 락 획득 (최대 10초 대기). 점유 시간을 정하지 않아, 락 안의 일이 끝날 때까지 watchdog이 연장한다
            boolean available = lock.tryLock(10, TimeUnit.SECONDS);

            if (!available) {
                throw new BusinessException(ErrorCode.INTERNAL_SERVER_ERROR);
            }

            // 2. Redis에 저장된 재고 수량을 가져옴 (미리 저장되어 있다고 가정)
            RAtomicLong stockCounter = redissonClient.getAtomicLong("product_stock:" + productId);

            // 3. Redis에서 먼저 재고를 깎음 (Atomic 연산)
            remainStock = stockCounter.addAndGet(-quantity);

            if (remainStock < 0) {
                // 재고가 없으면 깎았던 숫자를 다시 복구시키고 종료 (Rollback)
                stockCounter.addAndGet(quantity);
                throw new BusinessException(ErrorCode.OUT_OF_STOCK);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // InterruptedException 복구
            throw new BusinessException(ErrorCode.INTERNAL_SERVER_ERROR);
        } finally {
            if (lock.isLocked() && lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }

        // 4. 이벤트 발행은 락을 푼 뒤에 한다. 발행이 느려도 다른 주문이 락을 기다리지 않게 하기 위해서다
        String orderNumber = UUID.randomUUID().toString();
        OrderEvent event = new OrderEvent(orderNumber, userId, productId, quantity);
        // 발행보다 먼저 기록한다. 응답을 받은 클라이언트가 바로 조회해도 404가 나지 않게 하기 위해서다
        orderStatusService.recordPending(orderNumber);
        orderEventProducer.sendOrderEvent(event);
        log.info("[분산락] 주문 이벤트 발행 성공 (남은 Redis 재고: {})", remainStock);

        return orderNumber;
    }

    public String decreaseStockWithLua(Long productId, Long userId, Long quantity) {
        String stockKey = "product_stock:" + productId;

        // 1. Lua Script 정의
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

        // 2. 스크립트 실행
        // 핵심 포인트: StringCodec.INSTANCE를 주입하고, quantity도 String으로 변환해서 전달
        Object evalResult = redissonClient.getScript(StringCodec.INSTANCE)
                .eval(RScript.Mode.READ_WRITE,
                        script,
                        RScript.ReturnType.VALUE, // INTEGER 대신 VALUE 사용
                        java.util.Collections.singletonList(stockKey),
                        quantity.toString()); // Long을 순수 String으로 전달

        // 3. 반환값 처리 (Object를 Long으로 안전하게 캐스팅)
        Long result = Long.valueOf(evalResult.toString());
        String orderNumber;

        if (result >= 0) {
            orderNumber = UUID.randomUUID().toString();
            OrderEvent event = new OrderEvent(orderNumber, userId, productId, quantity);
            // 발행보다 먼저 기록한다. 응답을 받은 클라이언트가 바로 조회해도 404가 나지 않게 하기 위해서다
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
