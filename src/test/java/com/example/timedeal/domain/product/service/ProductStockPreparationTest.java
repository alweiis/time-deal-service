package com.example.timedeal.domain.product.service;

import com.example.timedeal.domain.order.entity.Order;
import com.example.timedeal.domain.order.repository.OrderRepository;
import com.example.timedeal.domain.product.dto.StockStatusResponse;
import com.example.timedeal.domain.product.entity.Product;
import com.example.timedeal.domain.product.repository.ProductRepository;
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
class ProductStockPreparationTest {

    @Autowired
    private ProductService productService;

    @Autowired
    private ProductRepository productRepository;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private RedissonClient redissonClient;

    @AfterEach
    void tearDown() {
        orderRepository.deleteAllInBatch();
        productRepository.deleteAllInBatch();
        redissonClient.getKeys().flushdb();
    }

    @Test
    @DisplayName("이미 있는 상품을 다시 준비하면 DB 재고와 Redis 재고를 요청한 값으로 재설정한다")
    void prepareProductForTest_resetsStockOfExistingProduct() {
        // given: 이전 측정으로 재고가 줄어든 상품
        Product product = productRepository.saveAndFlush(new Product("타임딜 상품", 10000L, 3L));
        redissonClient.getAtomicLong("product_stock:" + product.getId()).set(0L);

        // when
        productService.prepareProductForTest(product.getId(), "타임딜 상품", 10000L, 100L);

        // then
        StockStatusResponse status = productService.getStockStatus(product.getId());
        assertThat(status.dbStock()).isEqualTo(100L);
        assertThat(status.redisStock()).isEqualTo(100L);
    }

    @Test
    @DisplayName("재고를 음수로 준비하면 예외가 발생하고 기존 재고는 바뀌지 않는다")
    void prepareProductForTest_negativeStock_throwsException() {
        // given
        Product product = productRepository.saveAndFlush(new Product("타임딜 상품", 10000L, 3L));

        // when & then
        assertThatThrownBy(() -> productService.prepareProductForTest(product.getId(), "타임딜 상품", 10000L, -1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("재고는 0 이상이어야 합니다.");
        assertThat(productRepository.findById(product.getId()).orElseThrow().getStockQuantity()).isEqualTo(3L);
    }

    @Test
    @DisplayName("재고 현황은 상품의 DB 재고, Redis 재고, 주문 수를 함께 돌려준다")
    void getStockStatus_returnsDbStockRedisStockAndOrderCount() {
        // given
        Product product = productRepository.saveAndFlush(new Product("타임딜 상품", 10000L, 8L));
        redissonClient.getAtomicLong("product_stock:" + product.getId()).set(7L);
        orderRepository.save(Order.completed(UUID.randomUUID().toString(), 1L, product.getId(), 1L));
        orderRepository.save(Order.completed(UUID.randomUUID().toString(), 2L, product.getId(), 1L));

        // when
        StockStatusResponse status = productService.getStockStatus(product.getId());

        // then
        assertThat(status.dbStock()).isEqualTo(8L);
        assertThat(status.redisStock()).isEqualTo(7L);
        assertThat(status.orderCount()).isEqualTo(2L);
    }
}
