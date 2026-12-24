package com.example.timedeal.domain.product.service;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import com.example.timedeal.domain.order.consumer.OrderEventConsumer;
import com.example.timedeal.domain.order.entity.Order;
import com.example.timedeal.domain.order.entity.OrderStatus;
import com.example.timedeal.domain.order.event.OrderEvent;
import com.example.timedeal.domain.order.repository.OrderRepository;
import com.example.timedeal.domain.order.service.OrderStatusService;
import com.example.timedeal.domain.product.entity.Product;
import com.example.timedeal.domain.product.repository.ProductRepository;
import com.example.timedeal.support.ConcurrencyTestSupport.ConcurrencyResult;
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
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static com.example.timedeal.support.ConcurrencyTestSupport.runConcurrently;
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

    @Autowired
    private OrderEventConsumer orderEventConsumer;

    @Autowired
    private OrderStatusService orderStatusService;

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
    @DisplayName("버전 검사만 있는 차감: 동시에 차감하면 일부는 버전 충돌로 실패하지만 갱신 손실과 초과 판매는 없다")
    void decreaseStock_version_conflict_without_lost_update() throws InterruptedException {
        Long productId = savedProduct.getId();
        int initialStock = 10;

        ConcurrencyResult result = runConcurrently(
                () -> productService.decreaseStock(productId, 1L), 100);

        Long remainingStock = productRepository.findById(productId).orElseThrow().getStockQuantity();
        // 갱신 손실이 없다: 성공한 차감만큼 정확히 줄었다
        assertThat(remainingStock).isEqualTo(initialStock - result.successCount());
        // 초과 판매가 없다
        assertThat(result.successCount()).isLessThanOrEqualTo(initialStock);
        // 실패는 재고 부족 또는 버전 충돌뿐이다
        assertThat(result.failures())
                .hasSize(result.failureCount())
                .allSatisfy(e -> assertThat(e).isInstanceOfAny(
                        IllegalArgumentException.class,
                        ObjectOptimisticLockingFailureException.class));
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

        ConcurrencyResult result = runConcurrently(() -> optimisticLockFacade.decreaseStock(productId, 1L), 100);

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
        String orderNumber = UUID.randomUUID().toString();
        OrderEvent event = new OrderEvent(orderNumber, userId, productId, quantity);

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
    @DisplayName("재시도를 모두 실패한 주문은 DLT로 이동해 FAILED로 저장된다")
    void handleDlt_saves_failed_order_after_retries() {
        // given: 컨슈머가 일부러 실패시키는 상품 ID(999L). Redis 재고 확인을 통과하도록 재고 1개를 넣는다
        long failingProductId = 999L;
        RAtomicLong stockCounter = redissonClient.getAtomicLong("product_stock:" + failingProductId);
        stockCounter.set(1L);

        // when
        String orderNumber = redissonLockFacade.decreaseStockAndCreateOrder(failingProductId, 1L, 1L);

        // then: 재시도(2초 간격)를 거쳐 DLT에서 FAILED로 저장될 때까지 기다린다
        Awaitility.await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() ->
                        assertThat(orderRepository.findByOrderNumber(orderNumber))
                            .hasValueSatisfying(order -> assertThat(order.getStatus()).isEqualTo(OrderStatus.FAILED)));
    }

    @Test
    @DisplayName("이미 결과가 저장된 주문은 DLT로 다시 와도 덮어쓰지 않는다")
    void handleDlt_does_not_overwrite_existing_order() {
        // given: 이미 COMPLETED로 저장된 주문과 같은 주문 번호의 이벤트
        String orderNumber = UUID.randomUUID().toString();
        Order completedOrder = orderRepository.save(Order.completed(orderNumber, 1L, 1L, 1L));
        OrderEvent orderEvent = new OrderEvent(
                orderNumber, completedOrder.getUserId(), completedOrder.getProductId(), completedOrder.getQuantity());

        // when: 재시도와 상관없는 테스트라 Kafka를 거치지 않고 직접 호출한다
        orderEventConsumer.handleDlt(orderEvent, "order-create-topic-dlt");

        // then
        assertThat(orderRepository.findByOrderNumber(orderNumber))
                .hasValueSatisfying(order -> assertThat(order.getStatus()).isEqualTo(OrderStatus.COMPLETED));
    }

    @Test
    @DisplayName("접수한 주문을 Consumer가 처리하면 주문 번호로 COMPLETED를 조회할 수 있다")
    void decreaseStockWithLua_order_status_becomes_completed() {
        // given: Consumer의 중복 검사에 걸리지 않도록 고유한 traceId를 넣는다
        MDC.put("traceId", UUID.randomUUID().toString());
        String orderNumber;

        // when
        try {
            orderNumber = redissonLockFacade.decreaseStockWithLua(savedProduct.getId(), 1L, 1L);
        } finally {
            MDC.clear();
        }

        // then: 처리되기 전에는 PENDING이므로 COMPLETED가 될 때까지 기다린다
        Awaitility.await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(500))
                .untilAsserted(() ->
                        assertThat(orderStatusService.getOrderStatus(orderNumber).status())
                                .isEqualTo(OrderStatus.COMPLETED));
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
