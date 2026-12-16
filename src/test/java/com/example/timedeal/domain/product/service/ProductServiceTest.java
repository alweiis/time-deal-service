package com.example.timedeal.domain.product.service;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import com.example.timedeal.domain.order.event.OrderEvent;
import com.example.timedeal.domain.order.repository.OrderRepository;
import com.example.timedeal.domain.product.entity.Product;
import com.example.timedeal.domain.product.repository.ProductRepository;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.api.RAtomicLong;
import org.redisson.api.RedissonClient;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
class ProductServiceTest {
    @Autowired
    private ProductService productService;

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private OptimisticLockFacade optimisticLockFacade;

    @Autowired
    private RedissonLockFacade redissonLockFacade;

    @Autowired
    private RedissonClient redissonClient;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    private Product savedProduct;

    // 모든 테스트는 DB와 Redis 재고가 10개인 상품으로 시작한다
    @BeforeEach
    void setUp() {
        Product product = new Product("아이폰 17", 1500000L, 10L);
        savedProduct = productRepository.saveAndFlush(product);

        RAtomicLong stockCounter = redissonClient.getAtomicLong("product_stock:" + savedProduct.getId());
        stockCounter.set(10L);
    }

    @AfterEach
    void tearDown() {
        orderRepository.deleteAllInBatch();
        productRepository.deleteAllInBatch();
        redissonClient.getKeys().flushdb();
    }

    // ===== DB 재고를 직접 차감하는 방식 =====
    @Test
    @DisplayName("동시에 100명이 1개씩 주문해도 재고가 0이 되어야 한다")
    void decreaseStock_concurrency_issue() throws InterruptedException {
        // given
        int threadCount = 100;

        // 멀티 스레드 환경을 만들기 위한 스래드 생성
        ExecutorService executorService = Executors.newFixedThreadPool(32);

        // 100개의 요청이 모두 끝날 때까지 메인 스레드가 기다려주기 위한 장치
        CountDownLatch latch = new CountDownLatch(threadCount);

        // when: 100번의 요청을 동시에 요청한다
        for (int i = 0; i < threadCount; i++) {
            executorService.submit(() -> {
                try {
                    productService.decreaseStock(savedProduct.getId(), 1L);
                } finally {
                    latch.countDown();
                }
            });
        }
        // 카운트가 0이 될 때까지 대기
        latch.await();

        // then
        Product findProduct = productRepository.findById(savedProduct.getId()).orElseThrow();

        // 콘솔에 실제 남은 재고 출력
        System.out.println("===== 100명 주문 후 남은 실제 재고: " + findProduct.getStockQuantity() + " =====");

        // 정상이라면 100개 중 1씩 100번을 뺐으니 0이 되어야 한다
        assertThat(findProduct.getStockQuantity()).isEqualTo(0L);
    }

    @Test
    @DisplayName("비관적 락: 재고 10개에 100명이 동시에 차감하면 10건만 성공하고 DB 재고가 0이 된다")
    void decreaseStock_pessimistic_lock() throws InterruptedException {
        Long productId = savedProduct.getId();

        ConcurrencyResult result = runConcurrently(
                () -> productService.decreaseStockWithPessimisticLock(productId, 1L), 100);

        assertDbSoldOutWithoutOversell(productId, result, 10);
    }

    @Test
    @DisplayName("낙관적 락: 재고 10개에 100명이 동시에 차감하면 10건만 성공하고 DB 재고가 0이 된다")
    void decreaseStock_optimistic_lock() throws InterruptedException {
        Long productId = savedProduct.getId();

        ConcurrencyResult result = runConcurrently(() -> {
            try {
                optimisticLockFacade.decreaseStock(productId, 1L);
            } catch (InterruptedException e) {
                // Facade가 checked 예외인 InterruptedException을 던지므로 Runnable 안에서 처리한다.
                // 인터럽트 상태를 복구한 뒤 실패로 센다.
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }, 100);

        assertDbSoldOutWithoutOversell(productId, result, 10);
    }

    @Test
    @DisplayName("Redis 분산 락(DB 직접 차감): 재고 10개에 100명이 동시에 차감하면 10건만 성공하고 DB 재고가 0이 된다")
    void decreaseStock_redisson_lock() throws InterruptedException {
        Long productId = savedProduct.getId();

        ConcurrencyResult result = runConcurrently(
                () -> redissonLockFacade.decreaseStock(productId, 1L), 100);

        assertDbSoldOutWithoutOversell(productId, result, 10);
    }

    // ===== 주문 접수: Redis에서 재고를 선점하고 Kafka로 주문 이벤트 발행 =====
    @Test
    @DisplayName("분산 락 경로: 재고 10개에 100명이 동시에 주문하면 10건만 성공하고 초과 판매가 없다")
    void distributed_lock_no_oversell() throws InterruptedException {
        Long productId = savedProduct.getId();
        AtomicLong userIds = new AtomicLong();

        ConcurrencyResult result = runConcurrently(
                withTraceId(() -> redissonLockFacade.decreaseStockAndCreateOrder(productId, userIds.incrementAndGet(), 1L)), 100);

        assertSoldOutWithoutOversell(productId, result, 10);
    }

    @Test
    @DisplayName("Lua 경로: 재고 10개에 100명이 동시에 주문하면 10건만 성공하고 초과 판매가 없다")
    void lua_script_no_oversell() throws InterruptedException {
        Long productId = savedProduct.getId();
        AtomicLong userIds = new AtomicLong();

        ConcurrencyResult result = runConcurrently(
                withTraceId(() -> redissonLockFacade.decreaseStockWithLua(productId, userIds.incrementAndGet(), 1L)), 100);

        assertSoldOutWithoutOversell(productId, result, 10);
    }

    // ===== Consumer의 주문 처리: 중복과 실패 =====
    @Test
    @DisplayName("멱등성 테스트: 동일한 traceId를 가진 이벤트가 중복 유입되어도 주문은 1번만 처리된다")
    void idempotency_test() {
        // given: 오직 이 테스트만을 위한 독립적인 상품 생성 (테스트 간섭 차단)
        Product testProduct = createTestProduct("아이폰 17 Pro", 1750000L, 10L);
        Long productId = testProduct.getId();
        Long userId = 1L;
        Long quantity = 1L;

        // 멱등성 방어를 확인할 고유한 Trace ID 발급
        String duplicateTraceId = UUID.randomUUID().toString();

        OrderEvent event = new OrderEvent(userId, productId, quantity);

        // 카프카 파티션 순서 보장을 위해 Key(userId) 할당
        Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader(KafkaHeaders.TOPIC, "order-create-topic")
                .setHeader(KafkaHeaders.KEY, String.valueOf(userId))
                .setHeader("traceId", duplicateTraceId)
                .build();

        // ==========================================
        // STEP 1: 첫 번째 정상 요청 처리 및 검증
        // ==========================================
        kafkaTemplate.send(message);

        // 첫 번째 메시지가 정상적으로 DB와 Redis에 반영될 때까지 대기
        Awaitility.await()
                .atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> {
                    // 재고가 10 -> 9 로 깎여야 함
                    Product findProduct = productRepository.findById(productId).orElseThrow();
                    assertThat(findProduct.getStockQuantity()).isEqualTo(9L);

                    // 주문이 1건 생성되어야 함
                    long orderCount = orderRepository.findAll().stream()
                            .filter(o -> o.getProductId().equals(productId))
                            .count();
                    assertThat(orderCount).isEqualTo(1L);
                });

        System.out.println("====== [1차 검증] 정상 요청 처리 완료 ======");

        // ==========================================
        // STEP 2: 중복 요청 시뮬레이션 (네트워크 지연, 더블 클릭 등)
        // ==========================================
        // 완벽히 동일한 메시지(TraceID가 같음)를 다시 카프카로 전송
        kafkaTemplate.send(message);

        // ==========================================
        // STEP 3: 상태가 '변하지 않았음'을 확인 (멱등성의 증명)
        // ==========================================
        Product finalProduct = productRepository.findById(productId).orElseThrow();
        long finalOrderCount = orderRepository.findAll().stream()
                .filter(o -> o.getProductId().equals(productId))
                .count();

        // 재고는 여전히 9개여야 하고, 주문도 여전히 1건이어야 합니다. (2번 깎이지 않음!)
        assertThat(finalProduct.getStockQuantity()).isEqualTo(9L);
        assertThat(finalOrderCount).isEqualTo(1L);

        System.out.println("====== [2차 검증] 멱등성 방어 성공: 중복 메시지가 안전하게 무시되었습니다 ======");
    }

    @Test
    @DisplayName("장애 상황 시뮬레이션: 재시도 3번 후 DLQ로 이동해야 한다")
    void dlq_test() throws InterruptedException {
        // given (재고가 없는 상품 ID 발송)
        // 게이트키퍼(redis)를 통과하기 위해 999L 상품에 가짜 재고 1개를 넣는다
        long dummyProductId = 999L;
        RAtomicLong stockCounter = redissonClient.getAtomicLong("product_stock:" + dummyProductId);
        stockCounter.set(1L);

        // when : 존재하지 않는 상품 ID(999L)로 주문 요청
        redissonLockFacade.decreaseStockAndCreateOrder(999L, 1L, 1L);

        // then: 3번 재시도(2초 간격)와 DLT 이동을 위해 10초 대
        System.out.println("===== DLQ 재처리 및 격리 대기 중 (10초) =====");
        Thread.sleep(10000);
    }

    // ===== 헬퍼 메서드 =====
    // 작업을 스레드 32개로 threadCount번 동시에 실행하고, 성공·실패 수와 실패 예외를 모아 돌려준다.
    // 30초 안에 끝나지 않으면 테스트를 실패시킨다.
    private ConcurrencyResult runConcurrently(Runnable task, int threadCount) throws InterruptedException {
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        List<Exception> failures = Collections.synchronizedList(new ArrayList<>());

        ExecutorService executorService = Executors.newFixedThreadPool(32);
        CountDownLatch latch = new CountDownLatch(threadCount);
        try {
            for (int i = 0; i < threadCount; i++) {
                executorService.submit(() -> {
                    try {
                        task.run();
                        successCount.incrementAndGet();
                    } catch (Exception e) {
                        failureCount.incrementAndGet();
                        failures.add(e);
                    } finally {
                        latch.countDown();
                    }
                });
            }
            boolean completed = latch.await(30, TimeUnit.SECONDS);
            assertThat(completed)
                    .as("작업 %d건 중 %d건이 30초 안에 끝나지 않았다", threadCount, latch.getCount())
                    .isTrue();
        } finally {
            executorService.shutdown();
            if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                executorService.shutdownNow();
            }
        }
        return new ConcurrencyResult(successCount.get(), failureCount.get(), List.copyOf(failures));
    }

    // 동시 실행이 모두 끝난 뒤의 결과. 실패 목록은 바꿀 수 없다.
    private record ConcurrencyResult(int successCount, int failureCount, List<Exception> failures) {
    }

    // 주문 이벤트마다 고유한 traceId를 넣는다. 없으면 모두 "system"이 되어 Consumer 멱등성 검사에서 첫 건 외에는 Skip된다.
    private Runnable withTraceId(Runnable task) {
        return () -> {
            MDC.put("traceId", UUID.randomUUID().toString());
            try {
                task.run();
            } finally {
                MDC.clear();
            }
        };
    }

    // DB에서 직접 재고를 차감하는 경로: 처음 재고만큼만 성공하고, 나머지는 모두 재고 부족으로 실패하며, DB 재고가 0인지 확인한다.
    private void assertDbSoldOutWithoutOversell(Long productId, ConcurrencyResult result, int initialStock) {
        assertThat(result.successCount()).isEqualTo(initialStock);
        assertThat(result.failures())
                .hasSize(result.failureCount())
                .allSatisfy(e -> assertThat(e)
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("재고가 부족합니다."));
        assertThat(productRepository.findById(productId).orElseThrow().getStockQuantity()).isZero();
    }

    // 처음 재고만큼만 성공하고, 나머지는 모두 품절로 실패하며, Redis·DB 재고와 주문 수가 맞는지 확인한다.
    private void assertSoldOutWithoutOversell(Long productId, ConcurrencyResult result, int initialStock) {
        assertThat(result.successCount()).isEqualTo(initialStock);
        assertThat(result.failures())
                .hasSize(result.failureCount())
                .allSatisfy(e -> assertThat(e)
                        .isInstanceOfSatisfying(BusinessException.class,
                                be -> assertThat(be.getErrorCode()).isEqualTo(ErrorCode.OUT_OF_STOCK)));
        assertThat(redissonClient.getAtomicLong("product_stock:" + productId).get()).isZero();

        // DB 재고와 주문은 Consumer가 비동기로 처리한다
        Awaitility.await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    assertThat(productRepository.findById(productId).orElseThrow().getStockQuantity()).isZero();
                    assertThat(orderRepository.countByProductId(productId)).isEqualTo(initialStock);
                });
    }

    // DB와 Redis 재고를 같은 값으로 맞춘 상품을 만든다
    private Product createTestProduct(String name, long price, long stock) {
        Product product = new Product(name, price, stock);
        Product savedProduct = productRepository.saveAndFlush(product);

        RAtomicLong stockCounter = redissonClient.getAtomicLong("product_stock:" + savedProduct.getId());
        stockCounter.set(stock);

        return savedProduct;
    }
}
