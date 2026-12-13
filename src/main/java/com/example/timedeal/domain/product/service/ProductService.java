package com.example.timedeal.domain.product.service;

import com.example.timedeal.common.exception.BusinessException;
import com.example.timedeal.common.exception.ErrorCode;
import com.example.timedeal.domain.order.repository.OrderRepository;
import com.example.timedeal.domain.product.dto.StockStatusResponse;
import com.example.timedeal.domain.product.entity.Product;
import com.example.timedeal.domain.product.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RAtomicLong;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Slf4j
@RequiredArgsConstructor
public class ProductService {

    private final ProductRepository productRepository;
    private final OrderRepository orderRepository;
    private final RedissonClient redissonClient;

    @Transactional
    public void decreaseStock(Long id, Long quantity) {
        Product product = productRepository.findById(id)
                .orElseThrow(() -> new BusinessException(ErrorCode.PRODUCT_NOT_FOUND));
        product.decreaseStock(quantity);
    }

    @Transactional
    public void decreaseStockWithPessimisticLock(Long id, Long quantity) {
        Product product = productRepository.findByIdWithPessimisticLock(id)
                .orElseThrow(() -> new BusinessException(ErrorCode.PRODUCT_NOT_FOUND));

        product.decreaseStock(quantity);

        productRepository.saveAndFlush(product);
    }

    @Transactional
    public void decreaseStockWithOptimisticLock(Long id, Long quantity) {
        Product product = productRepository.findByIdWithOptimisticLock(id)
                .orElseThrow(() -> new BusinessException(ErrorCode.PRODUCT_NOT_FOUND));
        product.decreaseStock(quantity);
        productRepository.saveAndFlush(product);
    }

    /**
     * 부하 테스트 전에 상품의 DB 재고와 Redis 재고를 요청한 값으로 맞춘다.
     * 상품이 이미 있으면 재고를 다시 설정해서, 반복 측정해도 같은 조건에서 시작하게 한다.
     */
    @Transactional
    public void prepareProductForTest(Long productId, String name, Long price, Long stockQuantity) {
        Product product = productRepository.findById(productId)
                .orElseGet(() -> productRepository.save(new Product(name, price, stockQuantity)));
        product.resetStock(stockQuantity);

        RAtomicLong stockCounter = redissonClient.getAtomicLong("product_stock:" + product.getId());
        stockCounter.set(stockQuantity);

        log.info("테스트 준비 완료 - 상품 ID: {}, 이름: {}, DB/Redis 재고: {}",
                product.getId(), product.getName(), stockQuantity);
    }

    @Transactional(readOnly = true)
    public StockStatusResponse getStockStatus(Long productId) {
        Product product = productRepository.findById(productId)
                .orElseThrow(() -> new BusinessException(ErrorCode.PRODUCT_NOT_FOUND));

        RAtomicLong stockCounter = redissonClient.getAtomicLong("product_stock:" + productId);
        Long redisStock = stockCounter.isExists() ? stockCounter.get() : null;

        return new StockStatusResponse(
                productId,
                product.getStockQuantity(),
                redisStock,
                orderRepository.countByProductId(productId)
        );
    }
}
