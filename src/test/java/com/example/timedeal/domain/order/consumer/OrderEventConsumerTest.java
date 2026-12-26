package com.example.timedeal.domain.order.consumer;

import com.example.timedeal.domain.order.entity.OrderStatus;
import com.example.timedeal.domain.order.event.OrderEvent;
import com.example.timedeal.domain.order.repository.OrderRepository;
import com.example.timedeal.domain.product.entity.Product;
import com.example.timedeal.domain.product.repository.ProductRepository;
import com.example.timedeal.domain.product.service.ProductService;
import com.example.timedeal.support.TestcontainersConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;

// 재전달을 직접 호출로 만들기 위해 Kafka 리스너는 켜지 않는다
@SpringBootTest(properties = "spring.kafka.listener.auto-startup=false")
@ActiveProfiles("test")
@Import(TestcontainersConfig.class)
class OrderEventConsumerTest {

    @Autowired
    private OrderEventConsumer orderEventConsumer;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private RedissonClient redissonClient;

    @MockitoSpyBean
    private ProductService productService;

    @AfterEach
    void tearDown() {
        orderRepository.deleteAllInBatch();
        productRepository.deleteAllInBatch();
        redissonClient.getKeys().flushdb();
    }

    @Test
    @DisplayName("DB 처리에 실패한 주문 이벤트가 다시 전달되면 주문을 저장하고 재고를 한 번만 차감한다")
    void redelivered_event_after_db_failure_saves_order_once() {
        // given: 첫 번째 차감만 버전 충돌로 실패하고, 두 번째부터는 실제로 차감한다
        Product product = productRepository.saveAndFlush(new Product("아이폰 17", 1500000L, 10L));
        Long productId = product.getId();
        String orderNumber = UUID.randomUUID().toString();
        String traceId = UUID.randomUUID().toString();
        OrderEvent orderEvent = new OrderEvent(orderNumber, 1L, productId, 1L);

        doThrow(new ObjectOptimisticLockingFailureException(Product.class, productId))
                .doCallRealMethod()
                .when(productService).decreaseStock(productId, 1L);

        // when: 첫 번째 전달은 실패하고, 같은 이벤트가 다시 전달된다
        assertThatThrownBy(() -> orderEventConsumer.consumeOrderEvent(orderEvent, traceId))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
        orderEventConsumer.consumeOrderEvent(orderEvent, traceId);

        // then
        assertThat(orderRepository.findByOrderNumber(orderNumber))
                .hasValueSatisfying(order -> assertThat(order.getStatus()).isEqualTo(OrderStatus.COMPLETED));
        assertThat(productRepository.findById(productId).orElseThrow().getStockQuantity()).isEqualTo(9L);
    }

    @Test
    @DisplayName("이미 처리한 주문 이벤트가 다시 전달되면 예외 없이 건너뛰고 재고를 한 번만 차감한다")
    void duplicate_event_after_success_is_processed_once() {
        // given
        Product product = productRepository.saveAndFlush(new Product("아이폰 17", 1500000L, 10L));
        Long productId = product.getId();
        String traceId = UUID.randomUUID().toString();
        OrderEvent orderEvent = new OrderEvent(UUID.randomUUID().toString(), 1L, productId, 1L);

        // when: 첫 번째 전달은 성공하고, 같은 이벤트가 다시 전달된다
        orderEventConsumer.consumeOrderEvent(orderEvent, traceId);

        // then: 예외가 나면 불필요한 재시도를 거쳐 DLT로 가므로, 정상으로 끝나는지도 확인한다
        assertThatCode(() -> orderEventConsumer.consumeOrderEvent(orderEvent, traceId))
                .doesNotThrowAnyException();
        assertThat(orderRepository.count()).isEqualTo(1L);
        assertThat(productRepository.findById(productId).orElseThrow().getStockQuantity()).isEqualTo(9L);
    }
}
