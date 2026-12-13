package com.example.timedeal.domain.product.service;

import com.example.timedeal.domain.order.entity.Order;
import com.example.timedeal.domain.order.repository.OrderRepository;
import com.example.timedeal.domain.product.dto.StockStatusResponse;
import com.example.timedeal.domain.product.entity.Product;
import com.example.timedeal.domain.product.repository.ProductRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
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
    @DisplayName("재고 현황은 상품의 DB 재고, Redis 재고, 주문 수를 함께 돌려준다")
    void getStockStatus_returnsDbStockRedisStockAndOrderCount() {
        // given
        Product product = productRepository.saveAndFlush(new Product("타임딜 상품", 10000L, 8L));
        redissonClient.getAtomicLong("product_stock:" + product.getId()).set(7L);
        orderRepository.save(new Order(1L, product.getId(), 1L));
        orderRepository.save(new Order(2L, product.getId(), 1L));

        // when
        StockStatusResponse status = productService.getStockStatus(product.getId());

        // then
        assertThat(status.dbStock()).isEqualTo(8L);
        assertThat(status.redisStock()).isEqualTo(7L);
        assertThat(status.orderCount()).isEqualTo(2L);
    }
}
